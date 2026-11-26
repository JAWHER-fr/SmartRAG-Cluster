"""Nœud du cluster SmartRAG (A et B lancent le même programme).

Usage : python noeud.py NOM PORT URL_DU_PAIR
  Nœud A : python noeud.py A 5000 http://IP_DE_B:5001
  Nœud B : python noeud.py B 5001 http://IP_DE_A:5000
Variables : DATABASE_URL (PostgreSQL du nœud), IA_MODE, MAX_ACTIF (voir README.md).

Ce que fait chaque nœud :
  - charge     : compte les traitements lourds en cours ; au-delà de MAX_ACTIF il
                 redirige (HTTP 307) le nouvel utilisateur vers l'autre nœud ;
  - réplication: échange des évènements numérotés avec le pair (historique, documents,
                 morceaux + vecteurs) ; un nœud qui redémarre rattrape ce qu'il a raté ;
  - ingestion  : un gros document est coupé en morceaux, la moitié est indexée ici,
                 l'autre moitié par le pair, en parallèle.
"""
import io
import logging
import os
import sys
import threading
import time
import uuid
from datetime import datetime, timezone

import numpy as np
import requests
from flask import Flask, jsonify, request, send_from_directory

import ia
import stockage

app = Flask(__name__)
logging.getLogger("werkzeug").setLevel(logging.WARNING)

NOM = os.environ.get("NOEUD_NOM", "A")
PORT = int(os.environ.get("NOEUD_PORT", "5000"))
PAIR = os.environ.get("PAIR_URL", "http://127.0.0.1:5001").rstrip("/")
MAX_ACTIF = int(os.environ.get("MAX_ACTIF", "1"))  # traitements lourds simultanés
TAILLE_MORCEAU, CHEVAUCHEMENT, TAILLE_LOT = 500, 60, 8


# ---- Authentification ----
AUTH_MODE = os.environ.get("AUTH_MODE", "dev")  # "dev" (en-tête X-User, tests) ou "google"
GOOGLE_CLIENT_ID = os.environ.get("GOOGLE_CLIENT_ID", "")
CLUSTER_SECRET = os.environ.get("CLUSTER_SECRET", "")  # secret partagé entre A et B
_jetons = {}  # jeton Google déjà vérifié -> (email, expiration)
_transport = None


class NonAuthentifie(Exception):
    pass


def entetes_cluster():
    return {"X-Cluster-Secret": CLUSTER_SECRET}


def utilisateur_courant():
    """Adresse e-mail de l'utilisateur. En mode google : jeton ID Google vérifié ici, sans session."""
    global _transport
    if AUTH_MODE != "google":
        return request.headers.get("X-User", "demo@local")
    entete = request.headers.get("Authorization", "")
    if not entete.startswith("Bearer "):
        raise NonAuthentifie("connexion Google requise")
    jeton = entete[7:]
    connu = _jetons.get(jeton)
    if connu and connu[1] > time.time():
        return connu[0]
    try:
        from google.oauth2 import id_token
        if _transport is None:
            import cachecontrol
            import google.auth.transport.requests as gr
            _transport = gr.Request(session=cachecontrol.CacheControl(requests.Session()))
        infos = id_token.verify_oauth2_token(jeton, _transport, GOOGLE_CLIENT_ID)
    except Exception:
        raise NonAuthentifie("jeton Google invalide ou expiré")
    if not infos.get("email_verified"):
        raise NonAuthentifie("adresse e-mail non vérifiée")
    if len(_jetons) > 1000:
        for j in [j for j, (_, exp) in _jetons.items() if exp <= time.time()]:
            del _jetons[j]
    _jetons[jeton] = (infos["email"].lower(), infos["exp"])
    return _jetons[jeton][0]


def maintenant():
    return datetime.now(timezone.utc).isoformat()


# ====================== Charge du nœud ======================
_verrou_charge = threading.Lock()
_actifs = 0


def admettre():
    """Réserve une place de traitement. False si le nœud est déjà occupé."""
    global _actifs
    with _verrou_charge:
        if _actifs >= MAX_ACTIF:
            return False
        _actifs += 1
        return True


def liberer():
    global _actifs
    with _verrou_charge:
        _actifs -= 1


# ====================== Le pair : état et réplication ======================
pair = {"vivant": False, "charge": False, "echecs": 0, "vu": None, "nom": "pair"}
_verrou_tirage = threading.Lock()  # un seul "tirage" d'évènements à la fois
_reveil = threading.Event()


def interroger_pair():
    """Signal de vie : état du pair, ou None s'il ne répond pas (2 échecs = en panne)."""
    try:
        etat = requests.get(PAIR + "/statut", timeout=1.5).json()
        pair.update(vivant=True, charge=etat["charge"], echecs=0, vu=time.time(), nom=etat["noeud"])
        return etat
    except (requests.RequestException, ValueError, KeyError):
        pair["echecs"] += 1
        if pair["echecs"] >= 2 and pair["vivant"]:
            pair["vivant"] = False
            print(f"[panne] le pair {PAIR} ne répond plus")
        return None


def tirer_depuis_pair():
    """Récupère auprès du pair les évènements qui nous manquent. Retourne leur nombre."""
    with _verrou_tirage:
        etat = interroger_pair()
        if not etat:
            return 0
        recus = 0
        mien = stockage.vecteur()
        try:
            for origine, maxi in etat["vecteur"].items():
                local = mien.get(origine, 0)
                while local < maxi:
                    lot = requests.get(PAIR + "/replication/evenements", headers=entetes_cluster(),
                                       params={"origine": origine, "apres": local, "limite": 100},
                                       timeout=30).json()
                    if not lot:
                        break
                    bloque = False
                    for e in lot:
                        if not stockage.appliquer_distant(e):
                            bloque = True
                            break
                        local = e["num"]
                        recus += 1
                    if bloque:
                        break
        except requests.RequestException:
            pass
        if recus:
            print(f"[réplication] {recus} évènement(s) reçu(s) du pair")
        return recus


def boucle_replication():
    """Toutes les 2 s (ou dès qu'on est prévenu) : signal de vie + rattrapage."""
    while True:
        _reveil.wait(timeout=2)
        _reveil.clear()
        try:
            tirer_depuis_pair()
        except Exception as e:  # le thread ne doit jamais mourir
            print(f"[réplication] erreur : {e}")


def notifier_pair():
    """Prévient le pair qu'il y a du nouveau (il vient alors tirer les évènements)."""
    def envoi():
        try:
            requests.post(PAIR + "/replication/signal", headers=entetes_cluster(), timeout=1)
        except requests.RequestException:
            pass
    threading.Thread(target=envoi, daemon=True).start()


# ====================== Redirection ======================
def rediriger():
    """Nœud occupé : on envoie l'utilisateur vers le pair s'il est libre."""
    etat = interroger_pair()
    if etat and not etat["charge"]:
        url = PAIR + request.full_path.rstrip("?")
        print(f"[redirection] {request.path} -> {PAIR} (nœud {NOM} occupé)")
        rep = jsonify(redirection=url, raison=f"nœud {NOM} occupé")
        if request.headers.get("X-Web"):  # le navigateur ne peut pas lire un 307 inter-origine
            rep.status_code = 409
            return rep
        rep.status_code = 307
        rep.headers["Location"] = url
        return rep
    rep = jsonify(erreur="tous les nœuds sont occupés ou injoignables", reessayer_dans=2)
    rep.status_code = 503
    rep.headers["Retry-After"] = "2"
    return rep


# ====================== Documents : découpage et indexation ======================
def extraire_pages(nom, contenu):
    ext = nom.lower().rsplit(".", 1)[-1] if "." in nom else ""
    if ext == "pdf":
        from pypdf import PdfReader
        return [(i + 1, p.extract_text() or "") for i, p in enumerate(PdfReader(io.BytesIO(contenu)).pages)]
    if ext == "docx":
        from docx import Document  # pip install python-docx (facultatif)
        texte = "\n".join(p.text for p in Document(io.BytesIO(contenu)).paragraphs)
    else:  # txt, md, code, csv... : texte brut
        texte = contenu.decode("utf-8", errors="replace")
    return [(i // 3000 + 1, texte[i:i + 3000]) for i in range(0, len(texte), 3000)]


def decouper(pages):
    morceaux = []
    for num, texte in pages:
        texte = " ".join(texte.split())
        debut = 0
        while debut < len(texte):
            fin = min(len(texte), debut + TAILLE_MORCEAU)
            morceaux.append({"page": num, "texte": texte[debut:fin]})
            if fin == len(texte):
                break
            debut = fin - CHEVAUCHEMENT
    return morceaux


def indexer(doc_id, utilisateur, morceaux):
    """Calcule les embeddings et enregistre les morceaux (un évènement par morceau, par lots)."""
    for i in range(0, len(morceaux), TAILLE_LOT):
        lot = morceaux[i:i + TAILLE_LOT]
        vecs = ia.embed([m["texte"] for m in lot])
        stockage.creer_evenements(NOM, [
            ("morceau", {"id": m["id"], "doc_id": doc_id, "utilisateur": utilisateur,
                         "page": m["page"], "texte": m["texte"], "vecteur": v})
            for m, v in zip(lot, vecs)])
        notifier_pair()  # réplication au fil de l'eau


@app.post("/document")
def document():
    utilisateur = utilisateur_courant()  # refus immédiat si non connecté, sans prendre de place
    if not admettre():
        return rediriger()
    try:
        fichier = request.files.get("fichier")
        if not fichier:
            return jsonify(erreur="champ 'fichier' manquant"), 400
        t0 = time.time()
        try:
            pages = extraire_pages(fichier.filename, fichier.read())
        except Exception as e:
            return jsonify(erreur=f"lecture impossible : {e}"), 415
        morceaux = decouper(pages)
        if not morceaux:
            return jsonify(erreur="aucun texte trouvé dans le fichier"), 422
        doc_id = uuid.uuid4().hex[:12]
        for i, m in enumerate(morceaux):
            m["id"] = f"{doc_id}-{i}"  # identifiant déterministe : pas de doublon possible
        stockage.creer_evenements(NOM, [("document", {
            "id": doc_id, "utilisateur": utilisateur, "nom": fichier.filename,
            "nb_pages": len(pages), "nb_morceaux": len(morceaux), "cree_le": maintenant()})])
        notifier_pair()

        # --- Partage du travail : moitié ici, moitié chez le pair ---
        moitie = (len(morceaux) + 1) // 2
        les_miens, ceux_du_pair = morceaux[:moitie], morceaux[moitie:]
        etat = interroger_pair()
        mode, repartition = "local", {NOM: len(morceaux)}
        if ceux_du_pair and etat and not etat["charge"]:
            resultat = {}

            def travail_du_pair():
                try:
                    r = requests.post(PAIR + "/interne/indexer", timeout=900, headers=entetes_cluster(), json={
                        "doc_id": doc_id, "utilisateur": utilisateur, "morceaux": ceux_du_pair})
                    resultat["ok"] = r.status_code == 200
                except requests.RequestException:
                    resultat["ok"] = False

            fil = threading.Thread(target=travail_du_pair)
            fil.start()
            indexer(doc_id, utilisateur, les_miens)  # pendant que le pair fait sa moitié
            fil.join()
            if resultat.get("ok"):
                mode, repartition = "parallèle", {NOM: len(les_miens), etat["noeud"]: len(ceux_du_pair)}
            else:  # secours : le pair a lâché, on termine seuls ce qui manque
                print("[ingestion] le pair a échoué : je termine seul")
                tirer_depuis_pair()
                deja = stockage.ids_morceaux(doc_id)
                indexer(doc_id, utilisateur, [m for m in ceux_du_pair if m["id"] not in deja])
                repartition = {NOM: len(morceaux)}
        else:
            indexer(doc_id, utilisateur, morceaux)

        tirer_depuis_pair()  # récupère tout de suite les morceaux calculés par le pair
        complet = stockage.compter_morceaux(doc_id) == len(morceaux)
        duree = round(time.time() - t0, 2)
        print(f"[document] {fichier.filename} : {len(morceaux)} morceaux, mode {mode}, {duree}s")
        return jsonify(doc_id=doc_id, nom=fichier.filename, pages=len(pages), morceaux=len(morceaux),
                       mode=mode, repartition=repartition, complet=complet, duree=duree, noeud=NOM)
    finally:
        liberer()


@app.post("/interne/indexer")
def interne_indexer():
    """Appelé par le pair : indexer la part de morceaux qu'il nous confie."""
    if not admettre():
        return jsonify(occupe=True), 503
    try:
        d = request.get_json()
        t0 = time.time()
        indexer(d["doc_id"], d["utilisateur"], d["morceaux"])
        print(f"[ingestion] {len(d['morceaux'])} morceaux indexés pour le pair en {time.time() - t0:.1f}s")
        return jsonify(ok=True, morceaux=len(d["morceaux"]), noeud=NOM)
    finally:
        liberer()


# ====================== Questions ======================
def chercher(utilisateur, qv, doc_id=None, k=4):
    lignes = stockage.morceaux_utilisateur(utilisateur, doc_id)
    if not lignes:
        return []
    M = np.array([l["vecteur"] for l in lignes], dtype=float)
    q = np.array(qv, dtype=float)
    sims = (M @ q) / (np.linalg.norm(M, axis=1) * np.linalg.norm(q) + 1e-9)
    return [dict(lignes[i], score=float(sims[i])) for i in np.argsort(-sims)[:k]]


@app.post("/question")
def question():
    utilisateur = utilisateur_courant()
    if not admettre():
        return rediriger()
    try:
        d = request.get_json(force=True)
        q = d["question"]
        conv_id = d.get("conv_id") or uuid.uuid4().hex[:8]
        t0 = time.time()
        [qv] = ia.embed([q])
        trouves = chercher(utilisateur, qv, d.get("doc_id"))
        reponse = ia.generer(q, [m["texte"] for m in trouves])
        stockage.creer_evenements(NOM, [
            ("message", {"id": uuid.uuid4().hex, "utilisateur": utilisateur, "conv_id": conv_id,
                         "role": "user", "contenu": q, "cree_le": maintenant()}),
            ("message", {"id": uuid.uuid4().hex, "utilisateur": utilisateur, "conv_id": conv_id,
                         "role": "assistant", "contenu": reponse, "cree_le": maintenant()})])
        notifier_pair()
        return jsonify(reponse=reponse, conv_id=conv_id, noeud=NOM, duree=round(time.time() - t0, 2),
                       sources=[{"doc_id": m["doc_id"], "page": m["page"], "score": round(m["score"], 3),
                                 "extrait": m["texte"][:100]} for m in trouves])
    finally:
        liberer()


# ====================== Lecture, statut, réplication ======================
@app.errorhandler(NonAuthentifie)
def refuser_non_connecte(e):
    return jsonify(erreur=str(e), connexion_requise=True), 401


@app.before_request
def reserver_aux_noeuds():
    """Les routes de réplication et d'indexation ne sont ouvertes qu'à l'autre nœud (secret partagé)."""
    if CLUSTER_SECRET and request.path.startswith(("/replication", "/interne")) \
            and request.headers.get("X-Cluster-Secret") != CLUSTER_SECRET:
        return jsonify(erreur="accès réservé aux nœuds du cluster"), 403


@app.get("/config")
def config():
    return jsonify(auth=AUTH_MODE, client_id=GOOGLE_CLIENT_ID)


@app.get("/")
def page_accueil():
    return send_from_directory(os.path.join(os.path.dirname(os.path.abspath(__file__)), "web"), "index.html")


@app.after_request
def autoriser_origines(rep):
    """La page servie par A doit pouvoir appeler B (redirection, basculement)."""
    rep.headers["Access-Control-Allow-Origin"] = "*"
    rep.headers["Access-Control-Allow-Headers"] = "Content-Type, X-User, X-Web, Authorization"
    rep.headers["Access-Control-Allow-Methods"] = "GET, POST, OPTIONS"
    return rep


@app.get("/documents")
def documents():
    return jsonify(stockage.documents(utilisateur_courant()))


@app.get("/historique")
def historique():
    return jsonify(stockage.messages(utilisateur_courant(), request.args.get("conv_id")))


@app.get("/statut")
def statut():
    return jsonify(noeud=NOM, port=PORT, actif=_actifs, max_actif=MAX_ACTIF, charge=_actifs >= MAX_ACTIF,
                   vecteur=stockage.vecteur(), totaux=stockage.totaux(),
                   pair={"url": PAIR, "nom": pair["nom"], "vivant": pair["vivant"], "charge": pair["charge"]})


@app.get("/replication/evenements")
def replication_evenements():
    return jsonify(stockage.evenements_apres(request.args["origine"], int(request.args.get("apres", 0)),
                                             int(request.args.get("limite", 100))))


@app.post("/replication/signal")
def replication_signal():
    _reveil.set()
    return "", 204


if __name__ == "__main__":
    if len(sys.argv) >= 4:
        NOM, PORT, PAIR = sys.argv[1], int(sys.argv[2]), sys.argv[3].rstrip("/")
    if AUTH_MODE == "google" and not (GOOGLE_CLIENT_ID and CLUSTER_SECRET):
        sys.exit("AUTH_MODE=google exige GOOGLE_CLIENT_ID et CLUSTER_SECRET (voir README.md)")
    stockage.init()
    _reveil.set()  # rattrapage immédiat au démarrage
    threading.Thread(target=boucle_replication, daemon=True).start()
    print(f"Nœud {NOM} prêt sur le port {PORT} (pair : {PAIR}, IA : {ia.MODE}, max actif : {MAX_ACTIF})")
    app.run(host="0.0.0.0", port=PORT, threaded=True)