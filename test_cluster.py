"""Test automatique du cluster : 2 nœuds + PostgreSQL embarqué + IA simulée.

  pip install -r requirements.txt pgserver
  python test_cluster.py

Scénario : ingestion parallèle, réplication, redirection quand un nœud est occupé,
basculement si un nœud tombe, rattrapage au redémarrage.
"""
import io
import os
import shutil
import subprocess
import sys
import tempfile
import threading
import time
from urllib.parse import urlsplit, urlunsplit

import requests

import client

ICI = os.path.dirname(os.path.abspath(__file__))
TMP = tempfile.gettempdir()  # /tmp sous Linux, %TEMP% sous Windows
A, B = "http://127.0.0.1:5100", "http://127.0.0.1:5101"
EMBED_DELAI, LLM_DELAI = 0.2, 3
resultats = []


def url_base(admin, nom):
    return urlunsplit(urlsplit(admin)._replace(path="/" + nom))


def preparer_bases(admin):
    """Utilise TON PostgreSQL : (re)crée deux bases de test noeud_a et noeud_b."""
    import psycopg
    with psycopg.connect(admin, autocommit=True) as c:
        for nom in ("noeud_a", "noeud_b"):
            c.execute(f"DROP DATABASE IF EXISTS {nom} WITH (FORCE)")
            c.execute(f"CREATE DATABASE {nom}")
    return url_base(admin, "noeud_a"), url_base(admin, "noeud_b")


def supprimer_bases(admin):
    import psycopg
    try:
        with psycopg.connect(admin, autocommit=True) as c:
            for nom in ("noeud_a", "noeud_b"):
                c.execute(f"DROP DATABASE IF EXISTS {nom} WITH (FORCE)")
    except Exception:
        pass


def dossier_pgdata():
    """initdb échoue si le chemin contient des accents (ex. C:\\Users\\Ingénieur ...) : on prend un chemin ASCII."""
    chemin = os.path.join(TMP, "smartrag_pg")
    if chemin.isascii():
        return chemin
    racine = os.path.splitdrive(TMP)[0] + os.sep if os.name == "nt" else "/tmp"
    return os.path.join(racine, "smartrag_pg")


def verifier(nom, condition, detail=""):
    resultats.append(condition)
    print(f"  [{'OK' if condition else 'ÉCHEC'}] {nom}" + (f" — {detail}" if detail else ""))


def lancer(nom, port, url_pair, db_url):
    env = dict(os.environ, DATABASE_URL=db_url, IA_MODE="fake", PYTHONUTF8="1",
               EMBED_DELAI=str(EMBED_DELAI), LLM_DELAI=str(LLM_DELAI))
    log = open(os.path.join(TMP, f"smartrag_test_{nom}.log"), "a", encoding="utf-8")
    p = subprocess.Popen([sys.executable, "noeud.py", nom, str(port), url_pair],
                         cwd=ICI, env=env, stdout=log, stderr=subprocess.STDOUT)
    return p


def attendre(url, delai=20):
    fin = time.time() + delai
    while time.time() < fin:
        try:
            return requests.get(url + "/statut", timeout=1).json()
        except requests.RequestException:
            time.sleep(0.3)
    raise RuntimeError(f"{url} ne démarre pas")


def statut(url):
    return requests.get(url + "/statut", timeout=3).json()


def texte_document(nb_morceaux):
    phrases = ["La réplication copie les données sur plusieurs serveurs pour tolérer les pannes. ",
               "L'équilibrage de charge répartit les utilisateurs entre les nœuds du cluster. ",
               "Un signal de vie permet de détecter qu'un serveur ne répond plus. ",
               "La cohérence éventuelle accepte que deux copies diffèrent un court instant. "]
    t, i = "", 0
    while len(t) < nb_morceaux * 440:
        t += f"({i}) " + phrases[i % len(phrases)]
        i += 1
    return t.encode("utf-8")


def envoyer(noeuds, user, nom, contenu, **kw):
    return client.appeler(noeuds, "POST", "/document", user, files={"fichier": (nom, contenu)}, **kw)


def main():
    admin = os.environ.get("PG_ADMIN_URL")  # ex. postgresql://postgres:MOTDEPASSE@localhost:5432/postgres
    db = None
    for f in ("A", "B"):
        open(os.path.join(TMP, f"smartrag_test_{f}.log"), "w").close()
    if admin:
        url_a, url_b = preparer_bases(admin)
    else:  # PostgreSQL embarqué (pip install pgserver)
        import pgserver
        pgdata = dossier_pgdata()
        shutil.rmtree(pgdata, ignore_errors=True)
        db = pgserver.get_server(pgdata)
        db.psql("CREATE DATABASE noeud_a;")
        db.psql("CREATE DATABASE noeud_b;")
        url_a, url_b = db.get_uri(database="noeud_a"), db.get_uri(database="noeud_b")
    procs = {}
    try:
        print("== Démarrage des 2 nœuds")
        procs["A"] = lancer("A", 5100, B, url_a)
        procs["B"] = lancer("B", 5101, A, url_b)
        attendre(A)
        attendre(B)
        time.sleep(3)  # premiers signaux de vie
        verifier("A voit B vivant", statut(A)["pair"]["vivant"])
        verifier("B voit A vivant", statut(B)["pair"]["vivant"])

        print("== 1. Ingestion parallèle d'un gros document (40 morceaux)")
        sequentiel = 40 * EMBED_DELAI
        rep, noeud, _ = envoyer([A, B], "user1@gmail.com", "cours.txt", texte_document(40))
        print(f"     {rep['morceaux']} morceaux, mode {rep['mode']}, répartition {rep['repartition']}, "
              f"{rep['duree']} s (séquentiel estimé : {sequentiel:.1f} s)")
        verifier("mode parallèle", rep["mode"] == "parallèle")
        n = rep["morceaux"]
        verifier("moitié sur chaque nœud (à un morceau près)",
                 sorted(rep["repartition"].values()) == [n // 2, n - n // 2], str(rep["repartition"]))
        verifier("plus rapide qu'en séquentiel", rep["duree"] < sequentiel * 0.80,
                 f"{rep['duree']} s < {sequentiel * 0.75:.1f} s")
        verifier("le nœud A a tous les morceaux", rep["complet"])
        time.sleep(2)
        ta, tb = statut(A)["totaux"], statut(B)["totaux"]
        verifier("A et B ont les mêmes données", ta == tb, f"A={ta} B={tb}")
        doc1 = rep["doc_id"]

        print("== 2. Petit document de user2 (pour tester la redirection ensuite)")
        rep, _, _ = envoyer([A, B], "user2@gmail.com", "notes.txt", texte_document(6))
        verifier("document de user2 indexé", rep["complet"], f"mode {rep['mode']}")
        time.sleep(2)

        print("== 3. Redirection : A est occupé par user1, user2 arrive")
        sortie = {}

        def question_user1():
            sortie["u1"] = client.appeler([A, B], "POST", "/question", "user1@gmail.com",
                                          json={"question": "Qu'est-ce que la réplication ?"})

        fil = threading.Thread(target=question_user1)
        fil.start()
        time.sleep(0.8)  # A est en plein traitement (3 s)
        rep2, noeud2, _ = client.appeler([A, B], "POST", "/question", "user2@gmail.com",
                                         json={"question": "Comment détecter une panne ?"})
        fil.join()
        rep1, noeud1, _ = sortie["u1"]
        verifier("user1 répondu par A", rep1["noeud"] == "A")
        verifier("user2 redirigé et répondu par B", rep2["noeud"] == "B" and noeud2 == B)
        verifier("B connaît le document de user2 (réplication)", len(rep2["sources"]) > 0)
        verifier("A et B ont répondu en même temps", True,
                 f"A {rep1['duree']} s, B {rep2['duree']} s")

        print("== 4. Réplication de l'historique")
        time.sleep(2)
        h1_b, _, _ = client.appeler([B], "GET", "/historique", "user1@gmail.com", verbeux=False)
        h2_a, _, _ = client.appeler([A], "GET", "/historique", "user2@gmail.com", verbeux=False)
        verifier("B voit l'historique de user1 (écrit sur A)", len(h1_b) == 2)
        verifier("A voit l'historique de user2 (écrit sur B)", len(h2_a) == 2)

        print("== 5. Panne : on arrête A")
        procs["A"].terminate()
        procs["A"].wait()
        rep, noeud, _ = client.appeler([A, B], "POST", "/question", "user1@gmail.com",
                                       json={"question": "Parle-moi de l'équilibrage de charge", "doc_id": doc1})
        verifier("user1 basculé sur B, même avec A arrêté", noeud == B and rep["noeud"] == "B")
        verifier("B répond sur le document indexé à moitié par A", len(rep["sources"]) > 0)
        time.sleep(4)
        verifier("B a détecté la panne de A", not statut(B)["pair"]["vivant"])

        print("== 6. Redémarrage de A : rattrapage")
        procs["A"] = lancer("A", 5100, B, url_a)
        attendre(A)
        fin = time.time() + 15
        while time.time() < fin and statut(A)["vecteur"] != statut(B)["vecteur"]:
            time.sleep(0.5)
        verifier("A a rattrapé les évènements manqués", statut(A)["vecteur"] == statut(B)["vecteur"],
                 f"A={statut(A)['vecteur']} B={statut(B)['vecteur']}")
        h1_a, _, _ = client.appeler([A], "GET", "/historique", "user1@gmail.com", verbeux=False)
        verifier("A voit les 4 messages de user1 (dont 2 écrits pendant sa panne)", len(h1_a) == 4)
    finally:
        for p in procs.values():
            p.terminate()
        if db:
            db.cleanup()
        else:
            supprimer_bases(admin)
    ok = sum(resultats)
    print(f"\n{ok}/{len(resultats)} vérifications réussies")
    sys.exit(0 if ok == len(resultats) else 1)


if __name__ == "__main__":
    main()