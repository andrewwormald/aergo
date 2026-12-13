import sys, os, re, urllib.request, urllib.parse, ssl
from html.parser import HTMLParser
BASE="https://theaeronfiles.com/"
OUT=sys.argv[1]
os.makedirs(OUT,exist_ok=True)
def get(u):
    r=urllib.request.urlopen(urllib.request.Request(u,headers={"User-Agent":"doc-reader"}),timeout=30)
    return r.read().decode("utf-8","replace")
class Links(HTMLParser):
    def __init__(s): super().__init__(); s.l=[]
    def handle_starttag(s,t,a):
        if t=="a":
            for k,v in a:
                if k=="href" and v: s.l.append(v)
class Text(HTMLParser):
    def __init__(s):
        super().__init__(); s.o=[]; s.depth=0; s.inart=False; s.pre=False; s.skip=0; s.title=""
        s.arts=0
    def handle_starttag(s,t,a):
        d=dict(a)
        if t=="article": s.inart=True
        if not s.inart: return
        if t in("script","style","svg","nav","button"): s.skip+=1; return
        if t in("h1","h2","h3","h4","h5","h6"): s.o.append("\n\n"+"#"*int(t[1])+" ")
        elif t=="pre": s.pre=True; s.o.append("\n\n```\n")
        elif t=="code" and not s.pre: s.o.append("`")
        elif t=="p": s.o.append("\n\n")
        elif t=="br": s.o.append("\n")
        elif t=="li": s.o.append("\n- ")
        elif t=="tr": s.o.append("\n| ")
        elif t in("td","th"): s.o.append(" ")
        elif t in("strong","b"): s.o.append("**")
        elif t=="img": s.o.append(f"\n[IMAGE: alt={d.get('alt','')} src={d.get('src','')}]\n")
        elif t=="a" and d.get("href","").startswith("http"): pass
    def handle_endtag(s,t):
        if t=="article": s.inart=False
        if not s.inart: return
        if t in("script","style","svg","nav","button") and s.skip: s.skip-=1; return
        if t=="a" and s.skip and s.o and s.o[-1]=="\0HL": pass
        if t=="pre": s.pre=False; s.o.append("\n```\n")
        elif t=="code" and not s.pre: s.o.append("`")
        elif t in("td","th"): s.o.append(" |")
        elif t in("strong","b"): s.o.append("**")
        elif t in("h1","h2","h3","h4","h5","h6"): s.o.append("\n")
    def handle_data(s,x):
        if s.inart and not s.skip: s.o.append(x)
        elif s.inart and s.skip and False: pass
def conv(h):
    h=re.sub(r'<a [^>]*class="headerlink"[^>]*>.*?</a>','',h,flags=re.S)
    h=re.sub(r'<nav class="md-code__nav">.*?</nav>','',h,flags=re.S)
    def svgsub(m):
        s=m.group(0)
        if len(s)<600: return ''
        tx=[re.sub(r'<[^>]+>','',t).strip() for t in re.findall(r'>([^<>]*)<',s)]
        tx=[t for t in tx if t]
        return "\n\n[DIAGRAM TEXT: "+" ; ".join(tx)+"]\n\n" if tx else ''
    a=re.search(r'<article.*?</article>',h,flags=re.S)
    if a: h=h.replace(a.group(0),re.sub(r'<svg.*?</svg>',svgsub,a.group(0),flags=re.S))
    p=Text(); p.feed(h)
    t="".join(p.o).replace("\0HL","")
    t=re.sub(r"[ \t]+\n","\n",t); t=re.sub(r"\n{3,}","\n\n",t)
    return t.strip()
seen=set(); q=[BASE]
while q:
    u=q.pop(0)
    if u in seen: continue
    seen.add(u)
    try: h=get(u)
    except Exception as e: print("FAIL",u,e); continue
    path=u[len(BASE):].strip("/") or "index"
    fn=os.path.join(OUT,path.replace("/","__")+".md")
    open(fn,"w").write(f"SOURCE: {u}\n\n"+conv(h))
    open(fn+".html","w").write(h)
    L=Links(); L.feed(h)
    for l in L.l:
        a=urllib.parse.urljoin(u,l).split("#")[0]
        if a.startswith(BASE) and not re.search(r"\.(css|js|png|jpg|svg|ico|json|xml|gif|woff2?)$",a) and "/assets/" not in a and a not in seen and a not in q:
            q.append(a)
print(len(seen),"pages")
