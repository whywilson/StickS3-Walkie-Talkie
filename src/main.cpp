#include <Arduino.h>
#include <M5Unified.h>
#include <WiFi.h>
#include <esp_now.h>
#include <esp_task_wdt.h>
#include <esp_wifi.h>
#include <freertos/FreeRTOS.h>
#include <freertos/queue.h>

#include <algorithm>
#include <cmath>
#include <vector>
#include <deque>
#include <memory>

// ─────────────────────────── Constants ───────────────────────────
constexpr uint8_t kProtoMagic = 0xA7;
constexpr uint8_t kProtoVersion = 1;
constexpr uint8_t kPacketStart = 1;
constexpr uint8_t kPacketChunk = 2;
constexpr uint8_t kPacketEnd = 3;
constexpr uint8_t kPacketAck = 4;

constexpr int kSampleRate = 8000;
constexpr size_t kChunkBytes = 80;
constexpr int kMaxMessages = 12;
constexpr uint32_t kLongPressMs = 380;
constexpr uint8_t kChannel = 1;
constexpr uint32_t kMaxRecordSeconds = 30;
constexpr uint8_t kPlaybackVolume = 190;
constexpr uint8_t kDisplayBrightness = 56;
constexpr float kShakeDeltaThreshold = 1.15f;
constexpr uint32_t kShakeGuardMs = 220;
constexpr uint8_t kLoopDelayActiveMs = 8;
constexpr uint8_t kLoopDelayIdleMs = 35;
constexpr uint8_t kLoopDelayScreenOffMs = 70;
constexpr int kCpuFreqMhz = 80;
constexpr size_t kMaxRecordBytes = kSampleRate * kMaxRecordSeconds;
constexpr int kBottomBarH = 36;
constexpr int kRecordArcH = 86;
constexpr uint16_t kColorBg       = 0xEF7D;
constexpr uint16_t kColorTopBar   = 0x95EA;
constexpr uint16_t kColorBottomBar= 0xEF7D;
constexpr uint16_t kColorInBubble = 0xFFFF;
constexpr uint16_t kColorOutBubble= 0xBEF7;
constexpr uint16_t kColorRecordArc= 0x35EA;
constexpr uint16_t kColorSubMenuBg      = 0x0000;
constexpr uint16_t kColorSubMenuItemSel = 0xFD20;

const uint8_t kBroadcastMac[6] = {0xFF,0xFF,0xFF,0xFF,0xFF,0xFF};

// ─────────────────────────── App State ───────────────────────────
enum class SubMenu { NONE, OPEN };

struct AppState {
  SubMenu subMenu      = SubMenu::NONE;
  int     subMenuIndex = 0;
  bool    screenOff    = false;
  bool    uiDirty      = true;
};
AppState gApp;

// ─────────────────────────── Talkie structs ───────────────────────
struct __attribute__((packed)) VoiceHeader {
  uint8_t  magic; uint8_t version; uint8_t type; uint8_t reserved;
  uint32_t msgId; uint16_t seq; uint16_t payloadLen;
};
struct VoiceMessage {
  uint32_t msgId=0; bool outgoing=false; bool sent=false;
  bool delivered=false; bool played=false;
  uint8_t sender[6]={0}; uint32_t createdAtMs=0; uint16_t durationSec=0;
  std::vector<int8_t> audio;
};
struct PartialRx {
  uint32_t msgId=0; uint8_t sender[6]={0}; uint16_t expectedSeq=0;
  std::vector<int8_t> audio; uint32_t updatedAtMs=0;
};
struct RxEvent  { uint8_t mac[6]; uint16_t len; uint8_t payload[250]; };
struct PendingTx{ bool active=false; uint32_t msgId=0; size_t offset=0; uint32_t lastSendMs=0; };

QueueHandle_t gRxQueue = nullptr;
std::deque<VoiceMessage> gMessages;
std::deque<PartialRx>    gPartials;
std::deque<uint32_t>     gAutoPlayQueue;
std::vector<int8_t>      gRecordingBuffer;

int      gSelected=-1;
bool     gIsRecording=false, gIsPlaying=false;
uint32_t gCurrentMsgId=0; uint16_t gCurrentSeq=0;
uint32_t gMsgCounter=0,  gNodeId=0;
uint32_t gRecordStartMs=0, gLastUiMs=0;
float    gLastAx=0,gLastAy=0,gLastAz=0; bool gHasLastAccel=false;
uint32_t gActiveOutgoingMsgId=0;
PendingTx gPendingTx;
bool gSuspendUi=false;

// ─────────────────────────── Sub-menu ────────────────────────────
static const char* kSubMenuItems[]={"Screen Off"};
static const int kSubMenuCount=1;

// ─────────────────────────── Utilities ───────────────────────────
void touchWdt() { esp_task_wdt_reset(); }

void setScreenOff(bool off) {
  if (gApp.screenOff==off) return;
  gApp.screenOff=off;
  M5.Display.setBrightness(off?0:kDisplayBrightness);
  if (!off) gApp.uiDirty=true;
}

uint32_t makeMsgId() {
  ++gMsgCounter;
  return (gNodeId<<12)^gMsgCounter^(millis()&0x0FFF);
}
bool sameMac(const uint8_t*a,const uint8_t*b){ return memcmp(a,b,6)==0; }

void ensurePeer(const uint8_t*mac){
  if(esp_now_is_peer_exist(mac)) return;
  esp_now_peer_info_t p={};
  memcpy(p.peer_addr,mac,6); p.channel=kChannel; p.encrypt=false; p.ifidx=WIFI_IF_STA;
  esp_now_add_peer(&p);
}
void sendPacket(const uint8_t*target,uint8_t type,uint32_t msgId,uint16_t seq,
                const uint8_t*payload,uint16_t payloadLen){
  uint8_t raw[250]={0};
  VoiceHeader hdr={kProtoMagic,kProtoVersion,type,0,msgId,seq,payloadLen};
  memcpy(raw,&hdr,sizeof(hdr));
  if(payloadLen>0&&payload) memcpy(raw+sizeof(hdr),payload,payloadLen);
  esp_now_send(target,raw,sizeof(hdr)+payloadLen);
}
void sendAck(const uint8_t*target,uint32_t msgId){
  ensurePeer(target); sendPacket(target,kPacketAck,msgId,0,nullptr,0);
}

// ─────────────────────────── Top bar ─────────────────────────────
void drawTopStatus(int W, const char*title){
  M5.Display.fillRect(0,0,W,22,kColorTopBar);
  M5.Display.setFont(&fonts::AsciiFont8x16);
  M5.Display.setTextColor(TFT_BLACK,kColorTopBar);
  M5.Display.setCursor(4,3); M5.Display.print(title);

  int lvl=M5.Power.getBatteryLevel(); if(lvl<0)lvl=0; if(lvl>100)lvl=100;
  bool chg=(static_cast<int>(M5.Power.isCharging())==1);
  char pct[8]; int pctLen=snprintf(pct,sizeof(pct),"%d%%",lvl); if(pctLen<0)pctLen=0;
  const int rp=6, pctX=W-rp-(pctLen*6);
  const int iconW=16,iconH=9,iconY=6,capW=2,capH=4;
  const int iconX=pctX-(iconW+capW+4);
  M5.Display.drawRoundRect(iconX,iconY,iconW,iconH,2,TFT_DARKGREY);
  M5.Display.fillRect(iconX+iconW,iconY+(iconH-capH)/2,capW,capH,TFT_DARKGREY);
  int fw=((iconW-4)*lvl)/100;
  uint16_t fc=(lvl>20)?TFT_DARKGREEN:TFT_RED;
  if(fw>0) M5.Display.fillRect(iconX+2,iconY+2,fw,iconH-4,fc);
  if(chg){
    int cx=iconX+iconW/2,cy=iconY+iconH/2;
    M5.Display.drawLine(cx+1,cy-3,cx-1,cy,TFT_YELLOW);
    M5.Display.drawLine(cx-1,cy,cx+2,cy,TFT_YELLOW);
    M5.Display.drawLine(cx+2,cy,cx,cy+3,TFT_YELLOW);
  }
  M5.Display.setFont(nullptr);
  M5.Display.setTextColor(TFT_DARKGREY,kColorTopBar);
  M5.Display.setCursor(pctX,7); M5.Display.print(pct);
  M5.Display.setFont(&fonts::AsciiFont8x16);
}

// ─────────────────────────── Sub-menu overlay ────────────────────
void renderSubMenuOverlay(){
  const int W=M5.Display.width(), H=M5.Display.height();
  const int itemH=28,menuW=W-20,menuH=kSubMenuCount*itemH+12;
  const int menuX=10,menuY=(H-menuH)/2;
  M5.Display.fillRoundRect(menuX-2,menuY-2,menuW+4,menuH+4,8,TFT_DARKGREY);
  M5.Display.fillRoundRect(menuX,menuY,menuW,menuH,6,kColorSubMenuBg);
  M5.Display.setFont(&fonts::AsciiFont8x16);
  for(int i=0;i<kSubMenuCount;++i){
    int iy=menuY+6+i*itemH;
    bool sel=(i==gApp.subMenuIndex);
    uint16_t bg=sel?kColorSubMenuItemSel:0x3186;
    M5.Display.fillRoundRect(menuX+4,iy,menuW-8,itemH-4,4,bg);
    M5.Display.setTextColor(sel?TFT_BLACK:TFT_WHITE,bg);
    M5.Display.setCursor(menuX+12,iy+5);
    M5.Display.print(kSubMenuItems[i]);
  }
}

// ─────────────────────────── Talkie UI ───────────────────────────
void trimMessages(){
  while(gMessages.size()>kMaxMessages){ gMessages.pop_front(); if(gSelected>0)--gSelected; }
  if(!gMessages.empty()&&gSelected<0) gSelected=static_cast<int>(gMessages.size())-1;
}
void addMessage(VoiceMessage&&m){
  gMessages.push_back(std::move(m)); gSelected=static_cast<int>(gMessages.size())-1;
  trimMessages(); gApp.uiDirty=true;
}
void removeMessageById(uint32_t msgId){
  int ri=-1;
  for(int i=0;i<static_cast<int>(gMessages.size());++i) if(gMessages[i].msgId==msgId){ri=i;break;}
  if(ri<0)return;
  gMessages.erase(gMessages.begin()+ri);
  if(gMessages.empty()) gSelected=-1;
  else if(gSelected>=static_cast<int>(gMessages.size())) gSelected=static_cast<int>(gMessages.size())-1;
  else if(gSelected>ri) --gSelected;
  gApp.uiDirty=true;
}
VoiceMessage* findMessageById(uint32_t id){ for(auto&m:gMessages) if(m.msgId==id)return&m; return nullptr; }
int findMessageIndexById(uint32_t id){ for(int i=0;i<static_cast<int>(gMessages.size());++i) if(gMessages[i].msgId==id)return i; return-1; }
void enqueueAutoPlay(uint32_t id){
  if(std::find(gAutoPlayQueue.begin(),gAutoPlayQueue.end(),id)==gAutoPlayQueue.end()) gAutoPlayQueue.push_back(id);
}

void drawTick(int x,int y){ M5.Display.drawLine(x,y+2,x+2,y+5,TFT_GREEN); M5.Display.drawLine(x+2,y+5,x+6,y,TFT_GREEN); }
void drawStatusTicks(int x,int y,int count){ if(count<=0)return; drawTick(x,y); if(count>1)drawTick(x+7,y); }

void drawRecordingArc(int W,int H){
  M5.Display.fillCircle(W/2,H+(kRecordArcH/2),kRecordArcH,kColorRecordArc);
  int by=H-24;
  M5.Display.fillRoundRect(W/2-44,by,88,20,10,TFT_RED);
  M5.Display.setTextColor(TFT_WHITE,TFT_RED); M5.Display.setCursor(W/2-36,by+2); M5.Display.print("Recording");
}

void renderTalkieUi(){
  const int W=M5.Display.width(),H=M5.Display.height(); if(!W||!H)return;
  const int topBarH=22,botH=kBottomBarH,chatTop=topBarH+8,chatBottom=H-botH-2,rowH=28,bubbleH=20;
  M5.Display.fillScreen(kColorBg); M5.Display.setTextSize(1); M5.Display.setTextWrap(false,false);
  drawTopStatus(W,"Talkie");
  M5.Display.fillRect(0,H-botH,W,botH,kColorBottomBar);

  int vr=std::max(1,(chatBottom-chatTop)/rowH);
  int start=0; if(gSelected>=vr) start=gSelected-(vr-1);

  for(int row=0;row<vr;++row){
    int idx=start+row; if(idx>=(int)gMessages.size())break;
    const auto&msg=gMessages[idx];
    int y=chatTop+row*rowH+6; bool sel=(idx==gSelected),out=msg.outgoing;
    int sec=msg.durationSec>0?msg.durationSec:(int)msg.audio.size()/kSampleRate;
    int cs=(sec>(int)kMaxRecordSeconds)?(int)kMaxRecordSeconds:(sec<1?1:sec);
    int bw=52+(cs*(W-46-52))/(int)kMaxRecordSeconds;
    int bx=out?(W-bw-4):4; uint16_t bc=out?kColorOutBubble:kColorInBubble;
    M5.Display.fillRoundRect(bx,y,bw,bubbleH,5,bc);
    if(sel){ M5.Display.drawRoundRect(bx,y,bw,bubbleH,5,0x35EA); M5.Display.drawRoundRect(bx-1,y-1,bw+2,bubbleH+2,6,0x35EA); }
    char dev[8]; snprintf(dev,sizeof(dev),"%04X",(uint16_t)((msg.sender[4]<<8)|msg.sender[5]));
    M5.Display.fillRoundRect(bx+6,y-6,24,8,2,TFT_WHITE);
    M5.Display.setFont(nullptr); M5.Display.setTextColor(TFT_DARKGREY,TFT_WHITE); M5.Display.setCursor(bx+7,y-6); M5.Display.print(dev);
    M5.Display.setFont(&fonts::AsciiFont8x16);
    M5.Display.setCursor(bx+6,y+2); M5.Display.setTextColor(TFT_BLACK,bc);
    char ln[16]; snprintf(ln,sizeof(ln),"%2ds",sec); M5.Display.print(ln);
    if(out) drawStatusTicks(bx+bw-18,y+7,msg.delivered?2:(msg.sent?1:0));
    if(sel&&gIsPlaying){ int tx=bx+bw-12,ty=y+bubbleH/2; M5.Display.fillTriangle(tx-4,ty-4,tx-4,ty+4,tx+4,ty,TFT_DARKGREEN); }
  }
  if(gIsRecording) drawRecordingArc(W,H);
  if(gApp.subMenu==SubMenu::OPEN) renderSubMenuOverlay();
}

// ─────────────────────────── Master render ───────────────────────
void renderUi(){
  if(gApp.screenOff) return;
  renderTalkieUi();
}
// ─────────────────────────── Playback ────────────────────────────
void playMessage(const VoiceMessage&msg){
  if(msg.audio.empty())return;
  gIsPlaying=true; renderUi();
  M5.Speaker.stop(); while(M5.Speaker.isPlaying())delay(1);
  M5.Mic.end(); delay(10); M5.Speaker.begin(); delay(80);
  M5.Speaker.setVolume(kPlaybackVolume);
  if(M5.Speaker.isEnabled()){
    int16_t*pcm=(int16_t*)heap_caps_malloc(msg.audio.size()*sizeof(int16_t),MALLOC_CAP_SPIRAM);
    if(!pcm) pcm=(int16_t*)malloc(msg.audio.size()*sizeof(int16_t));
    if(pcm){
      long long sum=0; for(size_t i=0;i<msg.audio.size();++i)sum+=msg.audio[i];
      int8_t mean=sum/(long long)msg.audio.size();
      int16_t prev=0;
      for(size_t i=0;i<msg.audio.size();++i){
        int16_t s=msg.audio[i]-mean;
        if(abs((int)s)<12)s=0; s=(s+prev)/2; prev=s;
        int32_t u=(int32_t)s<<7; if(u>32767)u=32767; if(u<-32768)u=-32768; pcm[i]=(int16_t)u;
      }
      delay(10);
      M5.Speaker.playRaw((const int16_t*)pcm,msg.audio.size(),kSampleRate,false,1,0,true);
      while(M5.Speaker.isPlaying()){ M5.update(); if(M5.BtnA.wasClicked()){M5.Speaker.stop();break;} delay(10); touchWdt(); }
      free(pcm);
    }
  }
  M5.Speaker.end(); gIsPlaying=false; renderUi();
}

// ─────────────────────────── Recording ───────────────────────────
void beginRecording(){
  M5.Speaker.stop(); while(M5.Speaker.isPlaying())delay(1); M5.Mic.begin();
  gRecordingBuffer.clear(); gRecordingBuffer.shrink_to_fit(); gRecordingBuffer.reserve(kMaxRecordBytes);
  gCurrentMsgId=makeMsgId(); gCurrentSeq=0; gActiveOutgoingMsgId=0;
  gIsRecording=true; gRecordStartMs=millis(); gLastUiMs=millis();
  gHasLastAccel=false; gSuspendUi=false; gApp.uiDirty=true; renderUi(); touchWdt();
}
void cancelRecordingByShake(){
  if(!gIsRecording)return;
  gIsRecording=false; M5.Mic.end(); gRecordingBuffer.clear(); gRecordingBuffer.shrink_to_fit();
  gPendingTx.active=false;
  if(gActiveOutgoingMsgId) removeMessageById(gActiveOutgoingMsgId);
  gActiveOutgoingMsgId=0; gSuspendUi=false; gApp.uiDirty=true;
}
void finishRecording(){
  if(!gIsRecording)return; touchWdt();
  gIsRecording=false; M5.Mic.end();
  if(!gRecordingBuffer.empty()){
    VoiceMessage tx;
    tx.msgId=gCurrentMsgId; tx.outgoing=true; tx.createdAtMs=millis();
    tx.durationSec=std::max<uint16_t>(1,(millis()-gRecordStartMs)/1000);
    uint8_t lm[6]={0}; esp_read_mac(lm,ESP_MAC_WIFI_STA); memcpy(tx.sender,lm,6);
    std::swap(tx.audio,gRecordingBuffer); addMessage(std::move(tx));
    gActiveOutgoingMsgId=gCurrentMsgId;
    gPendingTx.active=true; gPendingTx.msgId=gCurrentMsgId; gPendingTx.offset=0; gPendingTx.lastSendMs=0; gCurrentSeq=0;
  }
  gRecordingBuffer.clear(); gRecordingBuffer.shrink_to_fit();
  gActiveOutgoingMsgId=0; gSuspendUi=false; gApp.uiDirty=true; touchWdt();
}
void captureAudioWhileRecording(){
  if(!gIsRecording)return; touchWdt();
  float ax=0,ay=0,az=0;
  if(M5.Imu.update()&&M5.Imu.getAccel(&ax,&ay,&az)){
    if(gHasLastAccel&&(millis()-gRecordStartMs)>kShakeGuardMs){
      float d=fabsf(ax-gLastAx)+fabsf(ay-gLastAy)+fabsf(az-gLastAz);
      if(d>kShakeDeltaThreshold){cancelRecordingByShake();return;}
    }
    gLastAx=ax;gLastAy=ay;gLastAz=az;gHasLastAccel=true;
  }
  if(millis()-gRecordStartMs>=kMaxRecordSeconds*1000UL){finishRecording();return;}
  static int16_t mic[256];
  if(M5.Mic.record(mic,256)) for(int i=0;i<256;++i) if(gRecordingBuffer.size()<kMaxRecordBytes) gRecordingBuffer.push_back((int8_t)(mic[i]>>8));
  touchWdt();
}

// ─────────────────────────── TX/RX ───────────────────────────────
void processPendingTx(){
  if(!gPendingTx.active)return; touchWdt();
  VoiceMessage*out=findMessageById(gPendingTx.msgId);
  if(!out){gPendingTx.active=false;gSuspendUi=false;gApp.uiDirty=true;return;}
  uint32_t now=millis();
  if(gPendingTx.lastSendMs&&now-gPendingTx.lastSendMs<5)return;
  if(gPendingTx.offset==0&&gCurrentSeq==0){
    sendPacket(kBroadcastMac,kPacketStart,gPendingTx.msgId,gCurrentSeq++,nullptr,0);
  } else if(gPendingTx.offset<out->audio.size()){
    size_t take=std::min(kChunkBytes,out->audio.size()-gPendingTx.offset);
    sendPacket(kBroadcastMac,kPacketChunk,gPendingTx.msgId,gCurrentSeq++,(const uint8_t*)(out->audio.data()+gPendingTx.offset),take);
    gPendingTx.offset+=take;
  } else {
    sendPacket(kBroadcastMac,kPacketEnd,gPendingTx.msgId,gCurrentSeq++,nullptr,0);
    out->sent=true; gPendingTx.active=false; gSuspendUi=false; gApp.uiDirty=true;
  }
  gPendingTx.lastSendMs=now; touchWdt();
}
PartialRx* findPartial(uint32_t id,const uint8_t*s){ for(auto&p:gPartials) if(p.msgId==id&&sameMac(p.sender,s))return&p; return nullptr; }
void removePartial(uint32_t id,const uint8_t*s){ gPartials.erase(std::remove_if(gPartials.begin(),gPartials.end(),[&](const PartialRx&p){return p.msgId==id&&sameMac(p.sender,s);}),gPartials.end()); }
void handleVoiceStart(const VoiceHeader&h,const uint8_t*s){ removePartial(h.msgId,s); PartialRx p; p.msgId=h.msgId; memcpy(p.sender,s,6); p.expectedSeq=h.seq+1; p.updatedAtMs=millis(); p.audio.reserve(32000); gPartials.push_back(std::move(p)); }
void handleVoiceChunk(const VoiceHeader&h,const uint8_t*s,const uint8_t*pl){ PartialRx*p=findPartial(h.msgId,s); if(!p)return; p->updatedAtMs=millis(); if(h.payloadLen>0){size_t o=p->audio.size();p->audio.resize(o+h.payloadLen);memcpy(p->audio.data()+o,pl,h.payloadLen);} p->expectedSeq=h.seq+1; }
void handleVoiceEnd(const VoiceHeader&h,const uint8_t*s){
  PartialRx*p=findPartial(h.msgId,s); if(!p)return;
  VoiceMessage rx; rx.msgId=h.msgId; rx.outgoing=false; rx.sent=rx.delivered=true;
  memcpy(rx.sender,s,6); rx.createdAtMs=millis(); rx.durationSec=std::max<uint16_t>(1,p->audio.size()/kSampleRate);
  rx.audio=std::move(p->audio); addMessage(std::move(rx)); enqueueAutoPlay(h.msgId);
  sendAck(s,h.msgId); removePartial(h.msgId,s);
}
void handleAck(const VoiceHeader&h,const uint8_t*){ for(auto&m:gMessages) if(m.outgoing&&m.msgId==h.msgId){m.delivered=true;gApp.uiDirty=true;break;} }
void processAutoPlayQueue(){
  if(gIsRecording||gIsPlaying)return;
  while(!gAutoPlayQueue.empty()){
    uint32_t id=gAutoPlayQueue.front(); gAutoPlayQueue.pop_front();
    VoiceMessage*m=findMessageById(id); if(!m||m->outgoing||m->played||m->audio.empty())continue;
    int idx=findMessageIndexById(id); if(idx>=0){gSelected=idx;gApp.uiDirty=true;}
    m->played=true; playMessage(*m); gApp.uiDirty=true; break;
  }
}
void processRxEvent(const RxEvent&ev){
  if(ev.len<sizeof(VoiceHeader))return;
  VoiceHeader hdr; memcpy(&hdr,ev.payload,sizeof(hdr));
  if(hdr.magic!=kProtoMagic||hdr.version!=kProtoVersion)return;
  if(sizeof(VoiceHeader)+hdr.payloadLen!=ev.len)return;
  const uint8_t*pl=ev.payload+sizeof(VoiceHeader);
  switch(hdr.type){
    case kPacketStart: handleVoiceStart(hdr,ev.mac); break;
    case kPacketChunk: handleVoiceChunk(hdr,ev.mac,pl); break;
    case kPacketEnd:   handleVoiceEnd(hdr,ev.mac); break;
    case kPacketAck:   handleAck(hdr,ev.mac); break;
    default:break;
  }
}
void onReceive(const uint8_t*mac,const uint8_t*data,int len){
  if(!mac||!data||len<=0||len>(int)sizeof(RxEvent::payload))return;
  RxEvent ev={}; memcpy(ev.mac,mac,6); ev.len=len; memcpy(ev.payload,data,len);
  xQueueSend(gRxQueue,&ev,0);
}
void cleanupPartials(){ uint32_t now=millis(); gPartials.erase(std::remove_if(gPartials.begin(),gPartials.end(),[&](const PartialRx&p){return now-p.updatedAtMs>15000;}),gPartials.end()); }

// ─────────────────────────── Setup ───────────────────────────────
void setupEspNow(){
  WiFi.mode(WIFI_STA); WiFi.disconnect(); WiFi.setSleep(false);
  esp_wifi_set_promiscuous(true); esp_wifi_set_channel(kChannel,WIFI_SECOND_CHAN_NONE); esp_wifi_set_promiscuous(false);
  if(esp_now_init()!=ESP_OK) ESP.restart();
  ensurePeer(kBroadcastMac); esp_now_register_recv_cb(onReceive);
}
void setupAudio(){
  auto sc=M5.Speaker.config(); sc.sample_rate=kSampleRate; sc.task_pinned_core=APP_CPU_NUM; M5.Speaker.config(sc);
  auto mc=M5.Mic.config(); mc.sample_rate=kSampleRate; mc.task_pinned_core=APP_CPU_NUM; M5.Mic.config(mc);
}
void setup(){
  auto cfg=M5.config(); cfg.output_power=true; cfg.pmic_button=false; M5.begin(cfg);
  setCpuFrequencyMhz(kCpuFreqMhz);
  M5.BtnA.setHoldThresh(kLongPressMs); M5.BtnB.setHoldThresh(kLongPressMs);
  M5.Display.setRotation(0); M5.Display.setFont(&fonts::AsciiFont8x16);
  M5.Display.setBrightness(kDisplayBrightness); M5.Display.fillScreen(TFT_BLACK);
  uint8_t mac[6]={0}; esp_read_mac(mac,ESP_MAC_WIFI_STA);
  gNodeId=(uint32_t(mac[3])<<16)|(uint32_t(mac[4])<<8)|mac[5];
  gRxQueue=xQueueCreate(24,sizeof(RxEvent));
  setupEspNow(); setupAudio(); renderUi();
}

// ─────────────────────────── Loop ────────────────────────────────
void loop(){
  M5.update(); touchWdt();

  // Screen off: any button wakes
  if(gApp.screenOff){
    if(M5.BtnA.wasClicked()||M5.BtnA.wasHold()||M5.BtnB.wasClicked()||M5.BtnB.wasHold()) setScreenOff(false);
    delay(kLoopDelayScreenOffMs); return;
  }

  // Sub-menu open: A-hold confirms (Screen Off), B dismisses
  if(gApp.subMenu==SubMenu::OPEN){
    if(M5.BtnA.wasHold()){
      gApp.subMenu=SubMenu::NONE; gApp.subMenuIndex=0; gApp.uiDirty=true;
      setScreenOff(true); // only item is Screen Off
    }
    if(M5.BtnB.wasClicked()){ gApp.subMenu=SubMenu::NONE; gApp.subMenuIndex=0; gApp.uiDirty=true; }
    captureAudioWhileRecording();
    if(!gSuspendUi&&gApp.uiDirty){ renderUi(); gApp.uiDirty=false; }
    delay(kLoopDelayIdleMs); return;
  }

  // Talkie
  if(M5.BtnB.wasHold()){ gApp.subMenu=SubMenu::OPEN; gApp.subMenuIndex=0; gApp.uiDirty=true; }
  else if(M5.BtnB.wasClicked()&&!gMessages.empty()){ gSelected=(gSelected+1)%(int)gMessages.size(); gApp.uiDirty=true; }
  if(!gIsRecording&&M5.BtnA.wasHold()) beginRecording();
  if(gIsRecording&&(M5.BtnA.wasReleased()||!M5.BtnA.isPressed())) finishRecording();
  if(!gIsRecording&&M5.BtnA.wasClicked()&&gSelected>=0&&gSelected<(int)gMessages.size()) playMessage(gMessages[gSelected]);
  captureAudioWhileRecording(); processPendingTx();
  RxEvent ev; while(xQueueReceive(gRxQueue,&ev,0)==pdTRUE) processRxEvent(ev);
  processAutoPlayQueue(); cleanupPartials();

  touchWdt();

  if(!gSuspendUi&&gApp.uiDirty){ renderUi(); gLastUiMs=millis(); gApp.uiDirty=false; }

  bool busy=gIsRecording||gIsPlaying||gPendingTx.active;
  delay(busy?kLoopDelayActiveMs:kLoopDelayIdleMs);
}