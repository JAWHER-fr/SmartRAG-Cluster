"""Couche IA d'un nœud : embeddings + génération de réponse.

IA_MODE=ollama (défaut) : utilise Ollama en local.
IA_MODE=fake            : simulation sans Ollama (tests, démonstration du cluster).
                          EMBED_DELAI = secondes simulées par morceau,
                          LLM_DELAI   = secondes simulées par réponse.

Pour brancher TON code RAG existant, remplace seulement embed() et generer().
"""
import hashlib
import math
import os
import re
import time

import requests

MODE = os.environ.get("IA_MODE", "ollama")
OLLAMA_URL = os.environ.get("OLLAMA_URL", "http://127.0.0.1:11434").rstrip("/")
MODELE_EMBED = os.environ.get("MODELE_EMBED", "nomic-embed-text")
MODELE_LLM = os.environ.get("MODELE_LLM", "llama3.2:3b")
EMBED_DELAI = float(os.environ.get("EMBED_DELAI", "0.1"))
LLM_DELAI = float(os.environ.get("LLM_DELAI", "3"))
DIM_FAKE = 128


def _embed_fake(texte):
    """Vecteur 'sac de mots' haché : deux textes qui partagent des mots sont proches."""
    time.sleep(EMBED_DELAI)
    v = [0.0] * DIM_FAKE
    for mot in re.findall(r"\w+", texte.lower()):
        v[int(hashlib.md5(mot.encode()).hexdigest(), 16) % DIM_FAKE] += 1.0
    norme = math.sqrt(sum(x * x for x in v)) or 1.0
    return [x / norme for x in v]


def embed(textes):
    """Liste de textes -> liste de vecteurs (même ordre)."""
    if MODE == "fake":
        return [_embed_fake(t) for t in textes]
    r = requests.post(f"{OLLAMA_URL}/api/embed",
                      json={"model": MODELE_EMBED, "input": textes}, timeout=600)
    if r.status_code == 404:  # anciennes versions d'Ollama : un appel par texte
        vecs = []
        for t in textes:
            r = requests.post(f"{OLLAMA_URL}/api/embeddings",
                              json={"model": MODELE_EMBED, "prompt": t}, timeout=600)
            r.raise_for_status()
            vecs.append(r.json()["embedding"])
        return vecs
    r.raise_for_status()
    return r.json()["embeddings"]


def generer(question, contextes):
    """Réponse du LLM à la question, à partir des extraits retrouvés."""
    if MODE == "fake":
        time.sleep(LLM_DELAI)
        if not contextes:
            return "[simulation] Aucun document indexé pour répondre."
        return f"[simulation] D'après {len(contextes)} extrait(s) : {contextes[0][:120]}..."
    if not contextes:
        return "Je n'ai trouvé aucun document indexé pour répondre à cette question."
    extraits = "\n\n".join(f"[{i + 1}] {c}" for i, c in enumerate(contextes))
    prompt = ("Réponds à la question en t'appuyant uniquement sur les extraits ci-dessous. "
              "Si la réponse n'y est pas, dis-le.\n\n"
              f"Extraits :\n{extraits}\n\nQuestion : {question}\nRéponse :")
    r = requests.post(f"{OLLAMA_URL}/api/generate",
                      json={"model": MODELE_LLM, "prompt": prompt, "stream": False}, timeout=900)
    r.raise_for_status()
    return r.json()["response"].strip()