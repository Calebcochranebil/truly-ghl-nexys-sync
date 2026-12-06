import os,json,time,urllib.request,urllib.error
T=os.environ["GHL_API_TOKEN"]; LOC="UnRg5aucXmJAUcbB3WWh"
def call(method,path,body=None,q=""):
    for t in range(5):
        try:
            r=urllib.request.Request("https://services.leadconnectorhq.com"+path+q,method=method,data=(json.dumps(body).encode() if body is not None else None),headers={"Authorization":"Bearer "+T,"Version":"2021-07-28","Content-Type":"application/json","Accept":"application/json","User-Agent":"truly-ghl-sync-dryrun/0.1"})
            return json.load(urllib.request.urlopen(r,timeout=60))
        except urllib.error.HTTPError as e:
            if e.code==429: time.sleep(3*(t+1)); continue
            return {"_err":e.code,"_body":e.read().decode()[:300]}
        except Exception as e:
            time.sleep(2)
    return {"_err":"fail"}
def search(filters=None,limit=1,**kw):
    b={"locationId":LOC,"pageLimit":limit}
    if filters: b["filters"]=filters
    b.update(kw)
    return call("POST","/contacts/search",b)
