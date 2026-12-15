import json, subprocess, time, urllib.request, websocket
EDGE = r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe"
nav = subprocess.Popen([EDGE, "--headless=new", "--disable-gpu", "--window-size=1600,1200",
                        "--remote-debugging-port=9223",
                        "--user-data-dir=C:\\Users\\apers\\AppData\\Local\\Temp\\edge-cdp2", "about:blank"],
                       stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
try:
    for _ in range(40):
        try:
            page = next(c for c in json.load(urllib.request.urlopen("http://127.0.0.1:9223/json", timeout=2))
                        if c["type"] == "page"); break
        except Exception: time.sleep(0.5)
    ws = websocket.create_connection(page["webSocketDebuggerUrl"], timeout=60)
    n = [0]
    def cmd(m, **p):
        n[0] += 1; ws.send(json.dumps({"id": n[0], "method": m, "params": p}))
        while True:
            r = json.loads(ws.recv())
            if r.get("id") == n[0]: return r
    cmd("Page.enable"); cmd("Runtime.enable")
    cmd("Page.navigate", url="http://localhost:8501/")
    time.sleep(16)
    for expr in ['document.querySelectorAll(\'button[role="tab"]\').length',
                 'document.querySelectorAll(\'[role="tab"]\').length',
                 'JSON.stringify([...document.querySelectorAll(\'[role="tab"]\')].map(e=>e.innerText))']:
        print(expr, "->", cmd("Runtime.evaluate", expression=expr, returnByValue=True)
              .get("result", {}).get("result", {}).get("value"))
    ws.close()
finally:
    nav.terminate()
