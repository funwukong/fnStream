"""网盘域（阶段 3 从 admin_api.py 拆出）。

夸克/UC/阿里扫码登录、cookie、resolve、列表、播放代理与 PanSou 分享。
"""
from __future__ import annotations

import asyncio
import base64
import json
import re
import urllib.parse

from fastapi import APIRouter, Depends, Request, Response
from fastapi.responses import HTMLResponse, JSONResponse, RedirectResponse, StreamingResponse

import catalog as catalogmod
import chartbind
import httpx
import providers
from admin_common import _require_admin_write
from fnlog import get_logger

_log = get_logger("app")

router = APIRouter(dependencies=[Depends(_require_admin_write)])


async def _json_body(request: Request) -> dict:
    try:
        return await request.json()
    except Exception:
        _log.debug("_json_body failed", exc_info=True)
        return {}



# ================= 网盘（夸克 / UC 等）登录/转存/直链 =================
try:
    import pan as _pan
except ImportError:  # 公开构建已删除 pan.py
    _pan = None  # type: ignore
try:
    import panuc as _panuc
except ImportError:  # 公开构建已删除 panuc.py
    _panuc = None  # type: ignore
try:
    import panali as _panali
except ImportError:  # 公开构建已删除 panali.py
    _panali = None  # type: ignore

# provider key -> 实现模块（前端按 key 调 /pan/<key>/...，quark 走无前缀旧路径）
_PAN_MODS = {"quark": _pan, "uc": _panuc, "ali": _panali}

def _pan_mod(key: str):
    from app import _PanUnsupported  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    m = _PAN_MODS.get(key or "quark")
    if m is None:
        raise _PanUnsupported("当前构建不含该网盘模块")
    return m

@router.post("/v/api/ext/pan/cache/clear")
async def pan_cache_clear():
    """手动清理网盘播放缓存（立即执行，返回每家删除数与释放空间）。"""
    from app import _pan_cache_cleanup_once, app  # noqa: E402,F401 延迟导入
    try:
        res = await _pan_cache_cleanup_once(force=True)
    except Exception as exc:  # noqa: BLE001
        _log.debug("pan cache clear failed", exc_info=True)
        return JSONResponse({"code": 500, "msg": str(exc)[:200]})
    total = sum(int((v or {}).get("deleted") or 0) for v in res.values())
    freed = sum(float((v or {}).get("freed") or 0) for v in res.values())
    return JSONResponse({"code": 0, "data": {"total": total,
                                            "freed": freed,
                                            "detail": res}})

@router.get("/v/api/ext/pan/status")
async def pan_status():
    from app import _PAN_PROVIDERS, app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    providers = [{"key": p["key"], "name": p["name"],
                  "playable": p["playable"]} for p in _PAN_PROVIDERS]
    logins = {}
    for key, mod in _PAN_MODS.items():
        if mod is not None:
            try:
                logins[key] = mod.account_info_safe()
            except Exception:  # noqa: BLE001
                _log.debug("pan_status failed", exc_info=True)
                pass
    supported = any(m is not None for m in _PAN_MODS.values())
    qk = logins.get("quark", {})
    return JSONResponse({"code": 0, "data": {
        "supported": supported, "providers": providers,
        "logins": logins, **qk}})

@router.post("/v/api/ext/pan/detect")
async def pan_detect(body: dict | None = None):
    """识别一段文本（播放地址/线路名）里的网盘资源。供前端角标与提示使用。"""
    from app import _PAN_LINKSTART_RE, _pan_match, app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    text = str((body or {}).get("text", ""))
    pv = _pan_match(text)
    linkstart = bool(_PAN_LINKSTART_RE.search(text))
    if not pv and not linkstart:
        return JSONResponse({"code": 0, "data": {"pan": False}})
    key = pv["key"] if pv else "quark"
    name = pv["name"] if pv else "网盘聚合(四盘)"
    playable = bool(pv and pv["playable"])
    mod = _PAN_MODS.get(key)
    logged = bool(playable and mod is not None and mod.logged_in())
    return JSONResponse({"code": 0, "data": {
        "pan": True, "key": key, "name": name,
        "playable": playable, "linkstart": linkstart,
        "logged_in": logged}})

async def _pan_qr_start(key: str):
    mod = _pan_mod(key)
    try:
        s = await asyncio.to_thread(mod.qr_start)
        try:
            s["qr_png"] = "data:image/png;base64," + (
                await asyncio.to_thread(
                    lambda: __import__("base64").b64encode(
                        mod.qr_png(s["qr_text"])).decode()))
        except Exception:  # noqa: BLE001
            _log.debug("_pan_qr_start failed", exc_info=True)
            pass
        return JSONResponse({"code": 0, "data": s})
    except Exception as exc:  # noqa: BLE001
        _log.debug("_pan_qr_start failed", exc_info=True)
        return JSONResponse({"code": 500, "msg": str(exc)[:200]})

@router.post("/v/api/ext/pan/qr/start")
async def pan_qr_start():
    from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    return await _pan_qr_start("quark")

@router.post("/v/api/ext/pan/uc/qr/start")
async def pan_uc_qr_start():
    from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    return await _pan_qr_start("uc")

@router.post("/v/api/ext/pan/ali/qr/start")
async def pan_ali_qr_start():
    from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    return await _pan_qr_start("ali")

@router.post("/v/api/ext/pan/ali/cred")
async def pan_ali_cred(req: Request):
    from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    body = await req.json()
    try:
        _panali.set_credentials(body.get("client_id", ""),
                                body.get("client_secret", ""))
        return JSONResponse({"code": 0})
    except Exception as exc:
        _log.debug("pan_ali_cred failed", exc_info=True)
        return JSONResponse({"code": 400, "msg": str(exc)[:200]})

_PAN_PAGE_HTML = """<!doctype html><html lang="zh-CN"><head>
<meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>网盘 · 登录</title>
<style>
body{margin:0;background:#0f1115;color:#e6e6e6;font-family:system-ui,-apple-system,"PingFang SC","Microsoft YaHei",sans-serif}
.wrap{max-width:480px;margin:0 auto;padding:24px 18px 48px}
h1{font-size:20px;margin:8px 0 4px}.sub{color:#8b93a7;font-size:13px;margin-bottom:16px}
.card{background:#171a21;border:1px solid #232733;border-radius:14px;padding:18px;margin-bottom:16px}
.row{display:flex;gap:10px;align-items:center;flex-wrap:wrap}
button{background:#3b82f6;color:#fff;border:0;border-radius:10px;padding:10px 16px;font-size:14px;cursor:pointer}
button.ghost{background:#262b36}
button:disabled{opacity:.5;cursor:not-allowed}
#qr{width:240px;height:240px;background:#fff;border-radius:12px;display:block;margin:6px auto;image-rendering:pixelated}
.muted{color:#8b93a7;font-size:12px}
.st{font-size:14px;padding:10px 12px;border-radius:10px;background:#10131a;border:1px solid #232733}
.st.ok{color:#4ade80}.st.bad{color:#f87171}.st.wait{color:#fbbf24}
textarea{width:100%;box-sizing:border-box;background:#10131a;color:#e6e6e6;border:1px solid #2a2f3c;border-radius:10px;padding:10px;font-size:12px;height:84px;resize:vertical}
input{flex:1;min-width:0;background:#10131a;color:#e6e6e6;border:1px solid #2a2f3c;border-radius:10px;padding:10px;font-size:13px}
a{color:#60a5fa}
.log{font-size:12px;color:#9aa3b8;white-space:pre-wrap;margin-top:8px;min-height:16px}
.tag{display:inline-block;background:#222b3a;color:#7db1ff;border-radius:6px;padding:1px 7px;font-size:11px;margin-left:6px}
.tabs{display:flex;gap:8px;margin-bottom:16px}
.tab{flex:1;text-align:center;padding:11px 0;border-radius:10px;background:#171a21;border:1px solid #232733;color:#9aa3b8;cursor:pointer;font-size:14px}
.tab.on{background:#3b82f6;color:#fff;border-color:#3b82f6}
.file{display:flex;justify-content:space-between;gap:8px;padding:8px 2px;border-bottom:1px solid #232733;font-size:13px}
.file button{padding:5px 10px;font-size:12px;white-space:nowrap}
.size{color:#8b93a7;font-size:11px;white-space:nowrap}
</style></head><body><div class="wrap">
<h1>网盘播放 <span class="tag">夸克 / UC / 阿里</span></h1>
<div class="sub">登录网盘后，资源站里的网盘分享链接会自动转存并原画播放（不占用安卓运行时）。凭据仅保存在本机 NAS。</div>

<div class="tabs">
  <div class="tab on" id="tab-quark" onclick="switchTab('quark')">夸克网盘</div>
  <div class="tab" id="tab-uc" onclick="switchTab('uc')">UC网盘</div>
  <div class="tab" id="tab-ali" onclick="switchTab('ali')">阿里云盘</div>
</div>

<div class="card" id="aliCredCard" style="display:none">
  <strong>阿里云盘 · 开放平台凭据（扫码前先填一次）</strong>
  <div class="muted" style="line-height:1.8;margin:8px 0">
阿里云盘网页接口有设备签名，本插件走官方开放平台，更稳定：<br>
1. 打开 <a href="https://open.alipan.com" target="_blank">open.alipan.com</a>，用你的阿里云盘账号登录 → 创建一个应用（类型选“网页应用”，回调地址填 <span class="tag">https://127.0.0.1</span> 即可，无需真正部署）；<br>
2. 复制应用的 <b>Client ID</b> 与 <b>Client Secret</b> 填入下方保存；<br>
3. 再点下方“生成二维码”，用阿里云盘 App 扫码授权（refresh_token 长效，会自动续期）。
也可不建应用，直接在“粘贴凭据”里贴入已有的 refresh_token。
  </div>
  <input id="aliCid" placeholder="Client ID" style="margin-bottom:8px">
  <input id="aliCsec" placeholder="Client Secret">
  <div style="height:8px"></div>
  <div class="row"><button onclick="saveAliCred()">保存凭据</button></div>
  <div class="log" id="credLog"></div>
</div>

<div class="card"><div class="st" id="st">读取登录状态…</div></div>

<div class="card">
  <strong>方式一 · 扫码登录</strong>
  <div class="row" style="justify-content:space-between;margin-top:8px">
<span class="muted" id="qrHint">用对应网盘 App 扫码</span>
<button id="btnQr" onclick="startQr()">生成二维码</button>
  </div>
  <img id="qr" alt="二维码" style="display:none">
  <div class="log" id="qrLog"></div>
  <div class="muted" style="margin-top:8px" id="qrTip">夸克：用夸克网盘 App 内「扫一扫」；若打开下载页请改用 Cookie。</div>
</div>

<div class="card">
  <strong>方式二 · 粘贴 Cookie</strong>
  <div style="height:8px"></div>
  <textarea id="ck" placeholder="登录网盘网页版后，F12 → Network → 复制任一请求的 Cookie 整行（需含 __pus / __puus）"></textarea>
  <div style="height:8px"></div>
  <div class="row"><button onclick="saveCk()">保存 Cookie</button><button class="ghost" onclick="doLogout()">退出登录</button></div>
  <div class="log" id="ckLog"></div>
</div>

<div class="card">
  <strong>测试 · 解析一个分享</strong>
  <div style="height:8px"></div>
  <input id="surl" placeholder="粘贴当前网盘的分享链接，提取码可附 ?pwd=xxxx">
  <div style="height:8px"></div>
  <div class="row"><button class="ghost" onclick="doResolve()">解析并转存</button></div>
  <div class="log" id="rsLog"></div>
</div>

<div class="card">
  <div class="row" style="justify-content:space-between">
<strong>我的转存</strong><button class="ghost" onclick="loadList()">刷新</button>
  </div>
  <div class="muted" style="margin:6px 0">显示当前网盘的 <b>fnmedia转存</b> 目录；影片点开可直接在本页播放。</div>
  <div id="myList" class="muted">登录后点刷新。</div>
</div>

<div class="card">
  <strong>支持的网盘</strong>
  <div style="height:8px"></div>
  <div id="pvList" class="muted">读取中…</div>
</div>

<div class="card">
  <strong>怎么知道某个资源是网盘资源？</strong>
  <div class="muted" style="line-height:1.9;margin-top:8px">
网盘资源的播放地址是<b>某家网盘的分享链接</b>。识别特征：<br>
① 线路/站点名带「<b>四盘 / 优夸 / 夸父 / 盘搜 / 聚盘搜 / 云盘</b>」等字样；<br>
② 播放地址形如 <span class="tag">pan.quark.cn/s/…</span><span class="tag">drive.uc.cn/s/…</span><span class="tag">alipan.com/s/…</span><span class="tag">pan.baidu.com/s/…</span>；<br>
③ 部分聚合源先给中转 <span class="tag">…/link_start/?redirect_to=pan_id_…</span> 再 302 跳转；<br>
本插件<b>自动识别</b>：已登录且支持的网盘直接转存原画；暂不支持的网盘会明确提示，可改选夸克 / UC 线路。
  </div>
</div>
</div>
<script>
const $=id=>document.getElementById(id);
let cur='quark', STATUS=null, pollTimer=null;
const META={
  quark:{name:'夸克网盘', qr:'请用夸克网盘 App 扫码确认…',
     tip:'夸克：用夸克网盘 App 内「扫一扫」；若打开下载页请改用 Cookie。',
     ph:'https://pan.quark.cn/s/xxxx  提取码可附 ?pwd=xxxx'},
  uc:{name:'UC网盘', qr:'请用手机 UC 浏览器 / UC网盘 App 扫码确认…',
  tip:'UC：用手机 UC 浏览器的「扫一扫」或 UC网盘 App 扫码；不行请改用 Cookie。',
  ph:'https://drive.uc.cn/s/xxxx  提取码可附 ?pwd=xxxx'},
  ali:{name:'阿里云盘', qr:'请用阿里云盘 App 扫码授权…',
   tip:'阿里云盘走官方开放平台：先在上方填 Client ID/Secret 保存，再生成二维码扫码；也可直接粘贴 refresh_token。',
   ph:'https://www.alipan.com/s/xxxx  提取码可附 ?pwd=xxxx'}
};
const base=p=>'/v/api/ext/pan/'+(p==='quark'?'':p+'/');
function show(el,cls,msg){el.className='st '+cls;el.textContent=msg;}
function log(id,msg){$(id).textContent=msg;}
async function api(p,body){
  const headers={'Content-Type':'application/json'};
  try{headers['x-fnmedia-admin-token']=localStorage.getItem('fnmedia_admin_token')||'';}catch(error){}
  const r=await fetch(p,{method:'POST',headers,body:body?JSON.stringify(body):undefined});
  return r.json();
}
function info(){return (STATUS.logins&&STATUS.logins[cur])||{};}
async function refresh(){
  STATUS=await (await fetch('/v/api/ext/pan/status')).json().then(j=>j.data||{});
  const d=info();
  const el=$('st');
  if(d.logged_in){
let extra='';
if(d.saved_ts){
  const ageH=(Date.now()/1000-d.saved_ts)/3600;
  if(cur==='ali') extra=' · 授权长效，自动续期';
  else if(ageH>=2.5) extra=' · <span style="color:#fbbf24">播放票据约3小时过期，若播放失败请重新扫码</span>';
  else extra=' · 已登录 '+ageH.toFixed(1)+' 小时';
}
show(el,'ok','当前：'+META[cur].name+' · 已登录：'+(d.nickname||'用户')+extra);
  }
  else if(STATUS.supported) show(el,'bad','当前：'+META[cur].name+' · 未登录');
  else show(el,'bad','当前构建不含网盘模块');
  $('qrHint').textContent=META[cur].name+' · 扫码';
  $('qrTip').textContent=META[cur].tip;
  $('surl').placeholder=META[cur].ph;
  $('aliCredCard').style.display=(cur==='ali')?'block':'none';
  $('ck').placeholder=(cur==='ali')
?'可直接粘贴阿里云盘的 refresh_token（alist 等工具可导出）；夸克/UC 才粘贴 Cookie'
:'登录网盘网页版后，F12 → Network → 复制任一请求的 Cookie 整行（需含 __pus / __puus）';
  const pv=$('pvList');
  if(Array.isArray(STATUS.providers)){
pv.innerHTML=STATUS.providers.map(p=>{
  const lg=STATUS.logins&&STATUS.logins[p.key]&&STATUS.logins[p.key].logged_in;
  const badge=lg?'<span style="color:#4ade80">已登录</span>'
    :p.playable?'<span style="color:#7db1ff">可登录</span>'
    :'<span style="color:#8b93a7">适配中</span>';
  return '<div style="display:inline-block;min-width:150px;margin:3px 10px 3px 0">'+p.name+'：'+badge+'</div>';
}).join('');
if(d.logged_in) loadList();
  }
}
function switchTab(p){
  cur=p;clearInterval(pollTimer);
  $('tab-quark').classList.toggle('on',p==='quark');
  $('tab-uc').classList.toggle('on',p==='uc');
  $('tab-ali').classList.toggle('on',p==='ali');
  $('qr').style.display='none';$('qr').removeAttribute('src');
  $('btnQr').disabled=false;
  ['qrLog','ckLog','rsLog'].forEach(i=>$(i).textContent='');
  refresh();
}
async function saveAliCred(){
  const client_id=$('aliCid').value.trim(),client_secret=$('aliCsec').value.trim();
  if(!client_id||!client_secret){log('credLog','请填写 Client ID 与 Client Secret');return;}
  log('credLog','保存中…');
  const j=await api('/v/api/ext/pan/ali/cred',{client_id,client_secret});
  log('credLog',j.code===0?'凭据已保存，可以生成二维码扫码授权了。':('失败：'+(j.msg||'')));
}
async function startQr(){
  $('btnQr').disabled=true;log('qrLog','正在生成…');
  const j=await api(base(cur)+'qr/start',{});
  if(j.code!==0){log('qrLog','生成失败：'+(j.msg||''));$('btnQr').disabled=false;return;}
  const d=j.data;$('qr').src=d.qr_png;$('qr').style.display='block';
  log('qrLog',META[cur].qr);
  clearInterval(pollTimer);
  pollTimer=setInterval(async()=>{
const p=await api(base(cur)+'qr/poll',d);
const pd=p.data||{};
if(pd.status==='success'){clearInterval(pollTimer);log('qrLog','登录成功 ✓ '+(pd.nickname||''));$('qr').style.display='none';$('btnQr').disabled=false;refresh();}
else if(pd.status==='expired'){clearInterval(pollTimer);log('qrLog','二维码已过期，请重新生成');$('btnQr').disabled=false;}
else if(pd.status==='scanned'){log('qrLog','已扫码，请在手机上确认…');}
  },2500);
}
async function saveCk(){
  const cookie=$('ck').value.trim();if(!cookie){log('ckLog','请粘贴 Cookie');return;}
  log('ckLog','校验中…');
  const j=await api(base(cur)+'cookie',{cookie});
  log('ckLog',j.code===0?('保存成功：'+((j.data||{}).nickname||'')):('失败：'+(j.msg||'')));
  if(j.code===0){$('ck').value='';refresh();}
}
async function doResolve(){
  const url=$('surl').value.trim();if(!url){log('rsLog','请填分享链接');return;}
  log('rsLog','解析+转存+取直链中（大文件可能较慢）…');
  const j=await api(base(cur)+'resolve',{url});
  if(j.code!==0){log('rsLog','失败：'+(j.msg||''));return;}
  const d=j.data;let s='标题：'+d.title+'\\n可播 '+d.items.filter(x=>x.url).length+' / '+d.items.length+' 集\\n';
  d.items.slice(0,12).forEach(x=>{s+='\\n'+(x.url?'▶ ':'⊘ ')+x.name+'  '+(x.size/1048576).toFixed(0)+'MB';});
  log('rsLog',s);
}
function fmtSize(n){if(!n)return'';if(n>1073741824)return(n/1073741824).toFixed(2)+'GB';if(n>1048576)return(n/1048576).toFixed(0)+'MB';return(n/1024).toFixed(0)+'KB';}
async function loadList(){
  const box=$('myList');box.textContent='读取中…';
  const r=await fetch(base(cur)+'list');const j=await r.json();
  if(j.code!==0){box.textContent=j.msg||'读取失败';return;}
  const items=(j.data&&j.data.items)||[];
  if(!items.length){box.textContent='转存目录暂无文件。播放资源站网盘链接后，文件会自动转存到这里。';return;}
  box.innerHTML=items.map(x=>{
const right=x.play?`<button onclick="playMine('${x.play}','${encodeURIComponent(x.name)}')">播放</button>`
  :(x.dir?'📁':'');
return `<div class="file"><span title="${x.name.replace(/"/g,'')}">${x.dir?'📁 ':'🎬 '}${x.name}</span><span style="display:flex;gap:8px;align-items:center"><span class="size">${fmtSize(x.size)}</span>${right}</span></div>`;
  }).join('');
}
function playMine(path,name){
  const url=path+(path.includes('?')?'&':'?')+'inline=1';
  let w=window.open('','_blank');
  if(w){w.document.write('<title>'+decodeURIComponent(name)+'</title><video src="'+url+'" controls autoplay style="width:100%;height:100%;background:#000"></video>');}
  else location.href=url;
}
async function doLogout(){if(!confirm('确认退出 '+META[cur].name+' 登录？'))return;await api(base(cur)+'logout',{});refresh();}
refresh();
</script></body></html>"""

@router.get("/v/api/ext/pan/page")
async def pan_page():
    from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    return HTMLResponse(_PAN_PAGE_HTML)

async def _pan_poll(key: str, req: Request):
    mod = _pan_mod(key)
    body = await req.json()
    try:
        r = await asyncio.to_thread(mod.qr_poll, body)
        return JSONResponse({"code": 0, "data": r})
    except Exception as exc:  # noqa: BLE001
        _log.debug("_pan_poll failed", exc_info=True)
        return JSONResponse({"code": 500, "msg": str(exc)[:200]})

@router.post("/v/api/ext/pan/qr/poll")
async def pan_qr_poll(req: Request):
    from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    return await _pan_poll("quark", req)

@router.post("/v/api/ext/pan/uc/qr/poll")
async def pan_uc_qr_poll(req: Request):
    from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    return await _pan_poll("uc", req)

@router.post("/v/api/ext/pan/ali/qr/poll")
async def pan_ali_qr_poll(req: Request):
    from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    return await _pan_poll("ali", req)

async def _pan_cookie(key: str, req: Request):
    mod = _pan_mod(key)
    body = await req.json()
    try:
        r = await asyncio.to_thread(mod.set_cookie, body.get("cookie", ""))
        return JSONResponse({"code": 0, "data": r})
    except Exception as exc:  # noqa: BLE001
        _log.debug("_pan_cookie failed", exc_info=True)
        return JSONResponse({"code": 400, "msg": str(exc)[:200]})

@router.post("/v/api/ext/pan/cookie")
async def pan_cookie(req: Request):
    from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    return await _pan_cookie("quark", req)

@router.post("/v/api/ext/pan/uc/cookie")
async def pan_uc_cookie(req: Request):
    from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    return await _pan_cookie("uc", req)

@router.post("/v/api/ext/pan/ali/cookie")
async def pan_ali_cookie(req: Request):
    from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    return await _pan_cookie("ali", req)


async def _pan_resolve(key: str, req: Request):
    mod = _pan_mod(key)
    body = await req.json()
    try:
        r = await asyncio.to_thread(
            mod.resolve_share, body.get("url", ""),
            body.get("passcode", ""))
        return JSONResponse({"code": 0, "data": r})
    except Exception as exc:  # noqa: BLE001
        _log.debug("_pan_resolve failed", exc_info=True)
        return JSONResponse({"code": 500, "msg": str(exc)[:200]})

@router.post("/v/api/ext/pan/resolve")
async def pan_resolve(req: Request):
    from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    return await _pan_resolve("quark", req)

@router.post("/v/api/ext/pan/uc/resolve")
async def pan_uc_resolve(req: Request):
    from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    return await _pan_resolve("uc", req)

@router.post("/v/api/ext/pan/ali/resolve")
async def pan_ali_resolve(req: Request):
    from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    return await _pan_resolve("ali", req)

@router.post("/v/api/ext/pansou/share")
async def pansou_share(req: Request):
    """PanSou 手动线：贴一条网盘分享链接（搜索未接通时的可用核心）。

    Body {"mg","url","index"?}；url 须是夸克/UC/阿里可转存分享链接。
    登记后立即 kick：已登录则后台转存，成功即 ready；未登录则置
    need_login，播放画面扫码后自动继续。不新增鉴权（与 /v/api/ext/pan/*
    一致，本批不接 admin_auth）。"""
    from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    import pansou as _pansou
    try:
        body = await req.json()
    except Exception:
        _log.debug("pansou_share bad body", exc_info=True)
        body = {}
    mg = str((body or {}).get("mg") or "").strip()
    url = str((body or {}).get("url") or "").strip()
    if not mg or not url:
        return JSONResponse({"code": 400, "msg": "缺少 mg 或 url"})
    try:
        idx = int((body or {}).get("index") or 0)
    except (TypeError, ValueError):
        idx = 0
    try:
        st = _pansou._pansou_set_manual_share(mg, url, idx)
    except ValueError as exc:
        return JSONResponse({"code": 400, "msg": str(exc)})
    _pansou._pansou_manual_kick(mg)
    return JSONResponse({"code": 0, "data": st})

@router.get("/v/api/ext/pansou/status")
async def pansou_status(req: Request):
    """PanSou 手动线状态查询：?mg=…，返回 state/title/provider/error 等。"""
    from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    import pansou as _pansou
    mg = (req.query_params.get("mg") or "").strip()
    return JSONResponse({"code": 0, "data": _pansou._pansou_status(mg)})

async def _pan_list(key: str, req: Request):
    mod = _pan_mod(key)
    fid = (req.query_params.get("fid") or "").strip()
    try:
        r = await asyncio.to_thread(mod.list_dir, fid)
        return JSONResponse({"code": 0, "data": r})
    except Exception as exc:  # noqa: BLE001
        _log.debug("_pan_list failed", exc_info=True)
        return JSONResponse({"code": 500, "msg": str(exc)[:200]})

@router.get("/v/api/ext/pan/list")
async def pan_list(req: Request):
    from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    return await _pan_list("quark", req)

@router.get("/v/api/ext/pan/uc/list")
async def pan_uc_list(req: Request):
    from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    return await _pan_list("uc", req)

@router.get("/v/api/ext/pan/ali/list")
async def pan_ali_list(req: Request):
    from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    return await _pan_list("ali", req)

async def _pan_logout(key: str):
    mod = _PAN_MODS.get(key)
    if mod is not None:
        await asyncio.to_thread(mod.logout)
    return JSONResponse({"code": 0})

@router.post("/v/api/ext/pan/logout")
async def pan_logout():
    from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    return await _pan_logout("quark")

@router.post("/v/api/ext/pan/uc/logout")
async def pan_uc_logout():
    from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    return await _pan_logout("uc")

@router.post("/v/api/ext/pan/ali/logout")
async def pan_ali_logout():
    from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    return await _pan_logout("ali")

# provider -> 播放代理注入的 Referer / 模块
_PAN_PLAY_REF = {"quark": "https://pan.quark.cn/", "uc": "https://drive.uc.cn/", "ali": "https://www.alipan.com/"}

def _pan_m3u8_absolutize(text: str, base_url: str) -> str:
    """把 HLS 清单的相对分片/密钥 URI 相对地址绝对化为真实网盘 CDN 地址。

    只做相对→绝对，不改写到本机；后续由通用 HLS 管道统一包 /seg 代理。"""
    def _abs(m):
        return m.group(1) + '"' + urllib.parse.urljoin(base_url, m.group(2)) + '"'
    out = []
    for line in text.splitlines():
        s = line.strip()
        if not s:
            continue
        if s.startswith("#"):
            if 'uri="' in s.lower():
                line = re.sub(r'(URI=)"([^"]+)"', _abs, line, flags=re.I)
            out.append(line)
        else:
            out.append(urllib.parse.urljoin(base_url, s))
    return "\n".join(out) + "\n"

async def _pan_stream(key: str, request: Request):
    mod = _pan_mod(key)
    fid = request.query_params.get("fid", "")
    if not fid:
        return JSONResponse({"code": 400, "msg": "缺少 fid"}, status_code=400)
    try:
        meta = await asyncio.to_thread(mod.playable, fid)
        url = meta["url"]
        cookie = await asyncio.to_thread(mod.auth_cookie_or_raise)
    except Exception as exc:  # noqa: BLE001
        _log.debug("_pan_stream failed", exc_info=True)
        return JSONResponse({"code": 500, "msg": str(exc)[:200]},
                            status_code=500)
    is_m3u8 = meta.get("m3u8") or ".m3u8" in url.split("?", 1)[0].lower()
    # 转码档（mkv 等不直出的源）夸克给的是 HLS 清单，且分片是【相对路径】。
    # 飞牛经 main.m3u8 通用管道播放时会以本端点地址作 base 再 urljoin，会拼错；
    # 故这里把清单内分片/密钥相对 URI 绝对化为【真实夸克 CDN 地址】（不指向
    # 本机）。通用管道随后会再统一包进 /seg 代理并在那里注入网盘 Cookie
    #（裸取夸克分片会 412）。
    if is_m3u8 and request.method == "GET":
        try:
            async with httpx.AsyncClient(trust_env=False,
                                        timeout=40) as pc:
                pr = await pc.get(url, headers={"Cookie": cookie})
            if pr.status_code == 200 and "#EXTM3U" in pr.text[:64]:
                body = _pan_m3u8_absolutize(pr.text, url)
                return Response(
                    body, media_type="application/vnd.apple.mpegurl",
                    headers={"Cache-Control": "no-store",
                             "Access-Control-Allow-Origin": "*"})
        except Exception:  # noqa: BLE001
            _log.info("pan m3u8 absolutize failed, passthrough",
                      exc_info=True)
    fwd = {"Cookie": cookie, "Referer": _PAN_PLAY_REF.get(key, "")}
    rng = request.headers.get("range")
    if rng:
        fwd["Range"] = rng
    client = httpx.AsyncClient(trust_env=False, timeout=60,
                               follow_redirects=True)
    try:
        upstream = await client.send(
            client.build_request(request.method, url, headers=fwd),
            stream=True)
    except Exception as exc:  # noqa: BLE001
        _log.debug("_pan_stream failed", exc_info=True)
        await client.aclose()
        return JSONResponse({"code": 502, "msg": str(exc)[:200]},
                            status_code=502)
    passthrough = ["content-type", "content-length", "content-range",
                   "accept-ranges", "last-modified", "etag"]
    headers = {k: v for k, v in upstream.headers.items()
               if k.lower() in passthrough}

    async def _gen():
        try:
            async for chunk in upstream.aiter_raw():
                yield chunk
        finally:
            await upstream.aclose()
            await client.aclose()

    return StreamingResponse(
        _gen(), status_code=upstream.status_code, headers=headers)



@router.api_route("/v/api/ext/pan/play", methods=["GET", "HEAD"])
async def pan_play(request: Request):
    """夸克原画 CDN：注入 Cookie 流式代理，透传 Range 支持拖动(206)。"""
    from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    return await _pan_stream("quark", request)

@router.api_route("/v/api/ext/pan/uc/play", methods=["GET", "HEAD"])
async def pan_uc_play(request: Request):
    """UC 网盘原画 CDN：同上。"""
    from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    return await _pan_stream("uc", request)

@router.api_route("/v/api/ext/pan/ali/play", methods=["GET", "HEAD"])
async def pan_ali_play(request: Request):
    """阿里云盘：开放平台转码 m3u8 或原画下载直链（直链自带签名，无需鉴权头）。"""
    from app import app  # noqa: E402,F401 延迟导入：避免与 app.py 循环导入
    return await _pan_stream("ali", request)
