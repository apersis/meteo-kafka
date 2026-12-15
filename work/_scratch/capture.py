"""Capture une page via le protocole CDP, en laissant au rendu du temps reel."""
import base64, json, subprocess, sys, time, urllib.request
import websocket

URL, SORTIE = sys.argv[1], sys.argv[2]
ATTENTE = float(sys.argv[3]) if len(sys.argv) > 3 else 12
HAUTEUR = int(sys.argv[4]) if len(sys.argv) > 4 else 1500
EDGE = r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe"

navigateur = subprocess.Popen(
    [EDGE, "--headless=new", "--disable-gpu", "--hide-scrollbars",
     f"--window-size=1600,{HAUTEUR}", "--remote-debugging-port=9222",
     "--user-data-dir=C:\\Users\\apers\\AppData\\Local\\Temp\\edge-cdp", "about:blank"],
    stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)

try:
    for _ in range(40):
        try:
            cibles = json.load(urllib.request.urlopen("http://127.0.0.1:9222/json", timeout=2))
            page = next(c for c in cibles if c["type"] == "page")
            break
        except Exception:
            time.sleep(0.5)
    else:
        raise SystemExit("Edge n'a pas ouvert son port de debogage")

    ws = websocket.create_connection(page["webSocketDebuggerUrl"], timeout=60)
    compteur = [0]

    def commande(methode, **params):
        compteur[0] += 1
        ws.send(json.dumps({"id": compteur[0], "method": methode, "params": params}))
        while True:
            reponse = json.loads(ws.recv())
            if reponse.get("id") == compteur[0]:
                return reponse.get("result", {})

    commande("Page.enable")
    commande("Runtime.enable")
    commande("Page.navigate", url=URL)
    time.sleep(ATTENTE)
    if len(sys.argv) > 5:                    # onglet a selectionner avant la capture
        commande("Runtime.evaluate",
                 expression=f'document.querySelectorAll(\'[role="tab"]\')[{sys.argv[5]}].click()')
        time.sleep(6)                      # temps reel : le websocket Streamlit doit repondre
    mesures = commande("Page.getLayoutMetrics")
    taille = mesures["cssContentSize"]
    cliche = commande("Page.captureScreenshot", format="png", captureBeyondViewport=True,
                      clip={"x": 0, "y": 0, "width": taille["width"],
                            "height": min(taille["height"], 6000), "scale": 1})
    with open(SORTIE, "wb") as f:
        f.write(base64.b64decode(cliche["data"]))
    print(f"{SORTIE} : {len(base64.b64decode(cliche['data']))} octets, "
          f"page {int(taille['width'])}x{int(taille['height'])}")
    ws.close()
finally:
    navigateur.terminate()
