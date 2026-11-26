"""Client du cluster SmartRAG : suit les redirections et bascule si un nœud tombe.

Usage :
  python client.py statut
  python client.py doc mon_cours.pdf
  python client.py question "Qu'est-ce que la réplication ?" [--conv ID] [--docid ID]
  python client.py documents
  python client.py historique [--conv ID]
Options : --noeuds http://IP_A:5000,http://IP_B:5001   --user adresse@gmail.com
"""
import argparse
import json
import os
import time
from urllib.parse import urlparse

import requests


def appeler(noeuds, methode, chemin, user="demo@local", tentatives=15, verbeux=True, **kw):
    """Appelle le cluster. Retourne (réponse JSON, nœud qui a répondu, code HTTP)."""
    ordre = list(noeuds)
    cible = ordre[0]
    for _ in range(tentatives):
        try:
            r = requests.request(methode, cible + chemin, headers={"X-User": user},
                                 allow_redirects=False, timeout=900, **kw)
        except requests.RequestException:
            if verbeux:
                print(f"  ! {cible} injoignable -> basculement sur le nœud suivant")
            ordre = ordre[1:] + ordre[:1]
            cible = ordre[0]
            time.sleep(0.5)
            continue
        if r.status_code == 307:  # nœud occupé : on va chez le pair
            p = urlparse(r.headers["Location"])
            nouveau = f"{p.scheme}://{p.netloc}"
            if verbeux:
                print(f"  -> {cible} occupé, redirection vers {nouveau}")
            cible = nouveau
            continue
        if r.status_code == 503:  # tout le monde est occupé : on patiente
            attente = float(r.headers.get("Retry-After", 2))
            if verbeux:
                print(f"  .. tous les nœuds sont occupés, nouvel essai dans {attente:.0f} s")
            ordre = ordre[1:] + ordre[:1]
            cible = ordre[0]
            time.sleep(attente)
            continue
        return r.json(), cible, r.status_code
    raise RuntimeError("aucun nœud disponible")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("commande", choices=["statut", "doc", "question", "documents", "historique"])
    ap.add_argument("argument", nargs="?")
    ap.add_argument("--noeuds", default="http://127.0.0.1:5000,http://127.0.0.1:5001")
    ap.add_argument("--user", default="demo@local")
    ap.add_argument("--conv")
    ap.add_argument("--docid")
    a = ap.parse_args()
    noeuds = [n.strip().rstrip("/") for n in a.noeuds.split(",")]

    if a.commande == "statut":
        for n in noeuds:
            try:
                print(n, json.dumps(requests.get(n + "/statut", timeout=2).json(), ensure_ascii=False))
            except requests.RequestException:
                print(n, "INJOIGNABLE")
        return
    if a.commande == "doc":
        with open(a.argument, "rb") as f:
            contenu = f.read()
        rep, noeud, _ = appeler(noeuds, "POST", "/document", a.user,
                                files={"fichier": (os.path.basename(a.argument), contenu)})
    elif a.commande == "question":
        rep, noeud, _ = appeler(noeuds, "POST", "/question", a.user,
                                json={"question": a.argument, "conv_id": a.conv, "doc_id": a.docid})
    elif a.commande == "documents":
        rep, noeud, _ = appeler(noeuds, "GET", "/documents", a.user)
    else:
        rep, noeud, _ = appeler(noeuds, "GET", "/historique" + (f"?conv_id={a.conv}" if a.conv else ""), a.user)
    print(f"[réponse du nœud {noeud}]")
    print(json.dumps(rep, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()