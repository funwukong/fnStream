"""Optional TMDB metadata client. Disabled by default and never used by search."""
from __future__ import annotations
import asyncio, difflib, re, time
import logging
_log = logging.getLogger("tmdb_client")
from collections import OrderedDict
import httpx

_CACHE=OrderedDict(); _INFLIGHT={}; _TTL=7*24*3600; _FAIL_TTL=600

def _key(title,year,kind,adult=False): return f"{kind}:{title.strip().lower()}:{year or ''}:{'a' if adult else ''}"
def _norm_title(s):
    return re.sub(r"[\s\-_:：·.,，。!！?？'\"“”‘’()（）\[\]【】]+","",str(s or "").strip().lower())
def _title_score(query,row):
    q=_norm_title(query); best=0.0
    for f in ("title","name","original_title","original_name"):
        c=_norm_title(row.get(f))
        if not q or not c: continue
        if q==c: return 1.0
        score=difflib.SequenceMatcher(None,q,c).ratio()
        if q in c or c in q: score=max(score,0.85)
        best=max(best,score)
    return best
def image_url(path,size='original'):
    # P2-10：图片前缀改读配置 tmdb_image_base（原先硬编码同一前缀，
    # 改配置键对行为零影响，属死配置）。读不到时回退默认前缀。
    base = "https://image.tmdb.org/t/p"
    try:
        import config as _cfg
    except ImportError:
        _cfg = None
    if _cfg is not None:
        try:
            base = str(_cfg.read("tmdb_image_base", base) or base).rstrip("/")
        except (AttributeError, TypeError, ValueError):
            pass
    return f"{base}/{size}{path}" if path else ''

async def lookup(title, year=None, kind='movie', *, api_key='', language='zh-CN', timeout=5, api_base='https://api.themoviedb.org/3', include_adult=False):
    if not api_key or not title: return None
    key=_key(title,year,kind,include_adult); now=time.time(); hit=_CACHE.get(key)
    if hit and now-hit[0] < (hit[2] if hit[2] else _TTL): return hit[1]
    if key in _INFLIGHT: return await asyncio.shield(_INFLIGHT[key])
    async def run():
        try:
            endpoint='tv' if kind in ('tv','series') else 'movie'
            params={'api_key':api_key,'query':title,'language':language,'page':1,'include_adult':str(bool(include_adult)).lower()}
            if year: params['first_air_date_year' if endpoint=='tv' else 'year']=str(year)
            async with httpx.AsyncClient(timeout=timeout,follow_redirects=True) as c:
                r=await c.get(api_base.rstrip('/')+'/search/'+endpoint,params=params)
                r.raise_for_status(); rows=(r.json() or {}).get('results') or []
            # 标题相似度校验防错配：取第一条不校验时中文描述性
            # 标题会配到毫不相干的片。低于阈值视为无匹配。
            def _conf(r):
                # 匹配置信度：标题归一相似度为主，年份差惩罚防同名错图；
                # 年份差>1 且标题非全等直接淘汰。
                s=_title_score(title,r)
                if year:
                    rd=str(r.get('release_date') or r.get('first_air_date') or '')
                    ry=int(rd[:4]) if rd[:4].isdigit() else 0
                    if ry:
                        diff=abs(ry-int(year))
                        if diff>1 and s<1.0: return 0.0
                        s-=0.15*diff
                return s
            scored=[(_conf(r),r) for r in rows if isinstance(r,dict)]
            scored=[x for x in scored if x[0]>=0.55]
            best_score,best=max(scored,key=lambda x:x[0]) if scored else (0.0,None)
            if not best: _CACHE[key]=(time.time(),None,_FAIL_TTL); return None
            data={'tmdb_id':best.get('id'),'original_title':best.get('original_title') or best.get('original_name'),
                  'original_language':best.get('original_language'),'overview':best.get('overview') or '',
                  'poster':image_url(best.get('poster_path')),'backdrop':image_url(best.get('backdrop_path')),
                  'vote_average':best.get('vote_average') or 0,'vote_count':best.get('vote_count') or 0,
                  'release_date':best.get('release_date') or best.get('first_air_date') or '',
                  'confidence':round(float(best_score),3)}
            _CACHE[key]=(time.time(),data,0); _CACHE.move_to_end(key)
            while len(_CACHE)>1000: _CACHE.popitem(last=False)
            return data
        except Exception:
            _log.debug("tmdb lookup failed", exc_info=True)
            _CACHE[key]=(time.time(),None,_FAIL_TTL); return None
    task=asyncio.create_task(run()); _INFLIGHT[key]=task
    try: return await task
    finally: _INFLIGHT.pop(key,None)
