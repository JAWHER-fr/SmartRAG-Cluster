"""Stockage PostgreSQL d'un nœud + journal d'évènements pour la réplication.

Chaque changement (document, morceau indexé, message) est un ÉVÈNEMENT numéroté
par son nœud d'origine : (origine, num). Les tables (documents, morceaux,
messages) sont dérivées de ces évènements, avec ON CONFLICT DO NOTHING : rejouer
un évènement ne crée jamais de doublon (idempotence).

Le "vecteur de version" {origine: dernier num reçu} suffit à dire à l'autre nœud
ce qui nous manque.
"""
import os
import threading

import psycopg
from psycopg.types.json import Jsonb

URL = os.environ.get("DATABASE_URL", "postgresql://postgres:postgres@localhost:5432/smartrag")
_verrou = threading.Lock()  # une seule écriture d'évènements locaux à la fois

SCHEMA = """
CREATE TABLE IF NOT EXISTS evenements (
    origine TEXT NOT NULL,
    num     INTEGER NOT NULL,
    type    TEXT NOT NULL,
    payload JSONB NOT NULL,
    PRIMARY KEY (origine, num)
);
CREATE TABLE IF NOT EXISTS documents (
    id TEXT PRIMARY KEY, utilisateur TEXT NOT NULL, nom TEXT NOT NULL,
    nb_pages INTEGER, nb_morceaux INTEGER, cree_le TIMESTAMPTZ
);
CREATE TABLE IF NOT EXISTS morceaux (
    id TEXT PRIMARY KEY, doc_id TEXT NOT NULL, utilisateur TEXT NOT NULL,
    page INTEGER, texte TEXT NOT NULL, vecteur DOUBLE PRECISION[] NOT NULL
);
CREATE INDEX IF NOT EXISTS morceaux_user ON morceaux (utilisateur);
CREATE INDEX IF NOT EXISTS morceaux_doc ON morceaux (doc_id);
CREATE TABLE IF NOT EXISTS messages (
    id TEXT PRIMARY KEY, utilisateur TEXT NOT NULL, conv_id TEXT NOT NULL,
    role TEXT NOT NULL, contenu TEXT NOT NULL, cree_le TIMESTAMPTZ
);
CREATE INDEX IF NOT EXISTS messages_user ON messages (utilisateur, conv_id);
"""


def connexion():
    return psycopg.connect(URL)


def init():
    with connexion() as c:
        c.execute(SCHEMA)


# ---------- Évènements ----------
def _appliquer(c, type_, p):
    """Applique un évènement aux tables (idempotent)."""
    if type_ == "document":
        c.execute("INSERT INTO documents (id, utilisateur, nom, nb_pages, nb_morceaux, cree_le) "
                  "VALUES (%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING",
                  (p["id"], p["utilisateur"], p["nom"], p["nb_pages"], p["nb_morceaux"], p["cree_le"]))
    elif type_ == "morceau":
        c.execute("INSERT INTO morceaux (id, doc_id, utilisateur, page, texte, vecteur) "
                  "VALUES (%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING",
                  (p["id"], p["doc_id"], p["utilisateur"], p["page"], p["texte"], p["vecteur"]))
    elif type_ == "message":
        c.execute("INSERT INTO messages (id, utilisateur, conv_id, role, contenu, cree_le) "
                  "VALUES (%s,%s,%s,%s,%s,%s) ON CONFLICT DO NOTHING",
                  (p["id"], p["utilisateur"], p["conv_id"], p["role"], p["contenu"], p["cree_le"]))


def vecteur():
    """{origine: dernier numéro d'évènement connu}."""
    with connexion() as c:
        return {o: n for o, n in c.execute("SELECT origine, MAX(num) FROM evenements GROUP BY origine")}


def creer_evenements(origine, liste):
    """Enregistre des évènements LOCAUX (numérotés à la suite) et les applique."""
    with _verrou, connexion() as c:
        n = c.execute("SELECT COALESCE(MAX(num), 0) FROM evenements WHERE origine=%s",
                      (origine,)).fetchone()[0]
        nums = []
        for type_, payload in liste:
            n += 1
            c.execute("INSERT INTO evenements (origine, num, type, payload) VALUES (%s,%s,%s,%s)",
                      (origine, n, type_, Jsonb(payload)))
            _appliquer(c, type_, payload)
            nums.append(n)
        return nums


def appliquer_distant(e):
    """Applique un évènement reçu de l'autre nœud, strictement dans l'ordre. True si appliqué."""
    with connexion() as c:
        n = c.execute("SELECT COALESCE(MAX(num), 0) FROM evenements WHERE origine=%s",
                      (e["origine"],)).fetchone()[0]
        if e["num"] != n + 1:
            return False
        c.execute("INSERT INTO evenements (origine, num, type, payload) VALUES (%s,%s,%s,%s)",
                  (e["origine"], e["num"], e["type"], Jsonb(e["payload"])))
        _appliquer(c, e["type"], e["payload"])
        return True


def evenements_apres(origine, apres, limite=100):
    with connexion() as c:
        lignes = c.execute("SELECT origine, num, type, payload FROM evenements "
                           "WHERE origine=%s AND num>%s ORDER BY num LIMIT %s",
                           (origine, apres, limite)).fetchall()
    return [{"origine": o, "num": n, "type": t, "payload": p} for o, n, t, p in lignes]


# ---------- Lecture ----------
def ids_morceaux(doc_id):
    with connexion() as c:
        return {r[0] for r in c.execute("SELECT id FROM morceaux WHERE doc_id=%s", (doc_id,))}


def compter_morceaux(doc_id):
    with connexion() as c:
        return c.execute("SELECT COUNT(*) FROM morceaux WHERE doc_id=%s", (doc_id,)).fetchone()[0]


def documents(utilisateur):
    with connexion() as c:
        lignes = c.execute(
            "SELECT d.id, d.nom, d.nb_pages, d.nb_morceaux, d.cree_le, "
            "(SELECT COUNT(*) FROM morceaux m WHERE m.doc_id = d.id) "
            "FROM documents d WHERE d.utilisateur=%s ORDER BY d.cree_le", (utilisateur,)).fetchall()
    return [{"id": i, "nom": n, "pages": p, "morceaux": m, "indexes": x, "cree_le": str(t)}
            for i, n, p, m, t, x in lignes]


def morceaux_utilisateur(utilisateur, doc_id=None):
    sql = "SELECT id, doc_id, page, texte, vecteur FROM morceaux WHERE utilisateur=%s"
    params = [utilisateur]
    if doc_id:
        sql += " AND doc_id=%s"
        params.append(doc_id)
    with connexion() as c:
        lignes = c.execute(sql, params).fetchall()
    return [{"id": i, "doc_id": d, "page": p, "texte": t, "vecteur": v} for i, d, p, t, v in lignes]


def messages(utilisateur, conv_id=None):
    sql = "SELECT conv_id, role, contenu, cree_le FROM messages WHERE utilisateur=%s"
    params = [utilisateur]
    if conv_id:
        sql += " AND conv_id=%s"
        params.append(conv_id)
    with connexion() as c:
        lignes = c.execute(sql + " ORDER BY cree_le, id", params).fetchall()
    return [{"conv_id": cv, "role": r, "contenu": ct, "cree_le": str(t)} for cv, r, ct, t in lignes]


def totaux():
    with connexion() as c:
        return {t: c.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0]
                for t in ("documents", "morceaux", "messages")}