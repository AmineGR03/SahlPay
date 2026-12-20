"""Genere les figures du rapport a partir des donnees reelles du projet.

    python rapport/make_figures.py

Toutes les figures sont calculees depuis les fichiers reellement produits par
le projet (``data/transactions_history.jsonl``, ``data/merchants.json``,
``data/scenarios_injectes.json``) : aucune valeur n'est saisie a la main. Les
chiffres cites dans le rapport sont ecrits en parallele dans
``rapport/stats.json``.
"""
from __future__ import annotations

import json
from collections import Counter, defaultdict
from datetime import datetime, timezone
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

RACINE = Path(__file__).resolve().parent.parent
FIG = Path(__file__).resolve().parent / "figures"
FIG.mkdir(parents=True, exist_ok=True)

BLEU = "#3b6ea5"
ORANGE = "#d98a3b"
ROUGE = "#c0392b"
VERT = "#2e8b57"
GRIS = "#7f8c8d"

ISO = "%Y-%m-%dT%H:%M:%SZ"

SEUIL_COMPTES_PAR_APPAREIL = 8
SEUIL_VIREMENTS_RECUS = 15
SEUIL_MONTANT_CYCLE = 1000.0


def style(ax) -> None:
    ax.spines[["top", "right"]].set_visible(False)
    ax.grid(axis="y", alpha=0.25)


def charger():
    evenements = []
    with (RACINE / "data/transactions_history.jsonl").open(encoding="utf-8") as fh:
        for ligne in fh:
            evenements.append(json.loads(ligne))
    merchants = {}
    with (RACINE / "data/merchants.json").open(encoding="utf-8") as fh:
        for ligne in fh:
            m = json.loads(ligne)
            merchants[m["merchant_id"]] = m
    verite = json.loads((RACINE / "data/scenarios_injectes.json").read_text(encoding="utf-8"))
    return evenements, merchants, verite


def main() -> None:
    evenements, merchants, verite = charger()
    stats = {"evenements": len(evenements)}
    completes = [e for e in evenements if e["status"] == "COMPLETED"]
    stats["completed"] = len(completes)

    # ------------------------------------------------------------------
    # 1. Volumetrie : cycle de vie des transactions et canaux
    # ------------------------------------------------------------------
    statuts = Counter(e["status"] for e in evenements)
    ordre = ["INITIATED", "AUTHORIZED", "COMPLETED", "REJECTED", "REVERSED"]
    canaux = Counter(e["channel"] for e in evenements)
    types = Counter(e["type"] for e in evenements)
    stats["statuts"] = dict(statuts)
    stats["canaux"] = dict(canaux)
    stats["types"] = dict(types)

    fig, (g, d) = plt.subplots(1, 2, figsize=(8.6, 3.1),
                               gridspec_kw={"width_ratios": [2.1, 1]})
    couleurs = [BLEU, BLEU, VERT, ROUGE, ORANGE]
    barres = g.bar(ordre, [statuts[s] for s in ordre], color=couleurs)
    g.bar_label(barres, fmt="%d", fontsize=8, padding=2)
    g.set_ylabel("Evenements")
    g.set_ylim(0, max(statuts.values()) * 1.18)
    g.set_title("Cycle de vie des transactions")
    g.tick_params(axis="x", rotation=18, labelsize=8)
    style(g)

    noms = list(canaux)
    barres = d.bar(noms, [canaux[c] for c in noms], color=[BLEU, ORANGE, GRIS])
    d.bar_label(barres, fmt="%d", fontsize=8, padding=2)
    d.set_ylim(0, max(canaux.values()) * 1.2)
    d.set_title("Canal d'initiation")
    style(d)
    fig.tight_layout()
    fig.savefig(FIG / "volumetrie.pdf")
    plt.close(fig)

    # ------------------------------------------------------------------
    # 2. Montant par ville (transactions COMPLETED)
    # ------------------------------------------------------------------
    total_ville = defaultdict(float)
    nb_ville = Counter()
    for e in completes:
        total_ville[e["city"]] += e["amount_mad"]
        nb_ville[e["city"]] += 1
    villes = sorted(total_ville, key=lambda v: -total_ville[v])
    stats["par_ville"] = {
        v: {"nb": nb_ville[v], "total": round(total_ville[v], 2),
            "moyen": round(total_ville[v] / nb_ville[v], 2)}
        for v in villes
    }

    fig, ax = plt.subplots(figsize=(8.0, 3.2))
    barres = ax.bar(villes, [total_ville[v] / 1000 for v in villes], color=BLEU)
    ax.bar_label(barres, fmt="%.0f", fontsize=7.5, padding=2)
    ax.set_ylabel("Montant encaisse (milliers de MAD)")
    ax.set_ylim(0, max(total_ville.values()) / 1000 * 1.18)
    ax.tick_params(axis="x", rotation=22, labelsize=8)
    jumeau = ax.twinx()
    jumeau.plot(villes, [total_ville[v] / nb_ville[v] for v in villes],
                color=ROUGE, marker="o", ms=4, lw=1.4, label="montant moyen")
    jumeau.set_ylabel("Montant moyen par transaction (MAD)", color=ROUGE)
    jumeau.tick_params(axis="y", labelcolor=ROUGE)
    jumeau.spines[["top"]].set_visible(False)
    ax.set_title("Montant encaisse par ville (transactions COMPLETED)")
    style(ax)
    fig.tight_layout()
    fig.savefig(FIG / "villes.pdf")
    plt.close(fig)

    # ------------------------------------------------------------------
    # 3. Retard des evenements, tel que le voit le moteur de streaming
    # ------------------------------------------------------------------
    # Le retard observable est l'ecart entre l'horodatage metier d'un evenement
    # et le plus grand horodatage deja vu dans le flux : c'est exactement la
    # grandeur que le watermark borne.
    retards = []
    maximum = None
    for e in evenements:
        instant = datetime.strptime(e["event_time"], ISO).replace(tzinfo=timezone.utc)
        if maximum is None or instant > maximum:
            maximum = instant
        else:
            retards.append((maximum - instant).total_seconds() / 60)
    stats["evenements_hors_ordre"] = len(retards)
    stats["part_hors_ordre"] = round(100 * len(retards) / len(evenements), 2)
    stats["retard_max_min"] = round(max(retards), 1) if retards else 0
    perdus = sum(1 for r in retards if r > 10)
    stats["au_dela_du_watermark"] = perdus

    fig, ax = plt.subplots(figsize=(7.4, 3.0))
    # Echelle logarithmique : le chevauchement normal des cycles de vie
    # (quelques secondes) ecraserait sinon completement la queue des vrais
    # retardataires, qui est la seule partie interessante.
    ax.set_yscale("log")
    ax.hist(retards, bins=60, color=BLEU, alpha=0.85)
    ax.axvline(10, color=ROUGE, ls="--", lw=1.5,
               label=f"watermark 10 min — {perdus} evenements au-dela")
    ax.set_xlabel("Retard apparent (minutes)")
    ax.set_ylabel("Evenements")
    ax.set_ylabel("Evenements (echelle log)")
    ax.set_title("Retard des evenements a l'arrivee dans le flux")
    ax.legend(frameon=False, fontsize=8)
    style(ax)
    fig.tight_layout()
    fig.savefig(FIG / "retards.pdf")
    plt.close(fig)

    # ------------------------------------------------------------------
    # 4. Bandes de montant
    # ------------------------------------------------------------------
    def bande(montant):
        if montant < 50:
            return "micro"
        if montant <= 2000:
            return "standard"
        return "eleve"

    bandes = Counter(bande(e["amount_mad"]) for e in completes)
    stats["bandes"] = dict(bandes)
    noms = ["micro", "standard", "eleve"]
    fig, ax = plt.subplots(figsize=(5.4, 2.7))
    barres = ax.bar(noms, [bandes[b] for b in noms], color=[GRIS, BLEU, ROUGE])
    ax.bar_label(barres, fmt="%d", fontsize=8, padding=2)
    ax.set_ylabel("Transactions")
    ax.set_ylim(0, max(bandes.values()) * 1.18)
    ax.set_title("Repartition des bandes de montant (UDF amount_band)")
    style(ax)
    fig.tight_layout()
    fig.savefig(FIG / "bandes.pdf")
    plt.close(fig)

    # ------------------------------------------------------------------
    # 5. Graphe : comptes par appareil et choix du seuil
    # ------------------------------------------------------------------
    comptes_par_appareil = defaultdict(set)
    payeurs_par_beneficiaire = defaultdict(set)
    for e in completes:
        comptes_par_appareil[e["device_id"]].add(e["payer_wallet"])
        if e["type"] == "P2P":
            payeurs_par_beneficiaire[e["payee_id"]].add(e["payer_wallet"])

    distribution = Counter(len(c) for c in comptes_par_appareil.values())
    stats["comptes_par_appareil"] = dict(sorted(distribution.items()))
    injectes = set(verite["appareils_partages"])

    courbe_seuils = list(range(3, 14))
    faux_positifs, retrouves = [], []
    for seuil in courbe_seuils:
        detectes = {d for d, c in comptes_par_appareil.items() if len(c) >= seuil}
        faux_positifs.append(len(detectes - injectes))
        retrouves.append(len(detectes & injectes))
    stats["courbe_seuil_appareil"] = {
        "seuils": courbe_seuils,
        "faux_positifs": faux_positifs,
        "retrouves": retrouves,
    }

    fig, (g, d) = plt.subplots(1, 2, figsize=(8.8, 3.1))
    cles = sorted(distribution)
    couleurs = [ROUGE if k >= SEUIL_COMPTES_PAR_APPAREIL else BLEU for k in cles]
    barres = g.bar([str(k) for k in cles], [distribution[k] for k in cles], color=couleurs)
    g.bar_label(barres, fmt="%d", fontsize=7.5, padding=2)
    g.set_yscale("log")
    g.set_xlabel("Comptes distincts utilisant l'appareil")
    g.set_ylabel("Appareils (echelle log)")
    g.set_title("Distribution du partage d'appareil")
    g.spines[["top", "right"]].set_visible(False)

    d.plot(courbe_seuils, faux_positifs, marker="o", ms=4, color=ROUGE,
           label="faux positifs")
    d.plot(courbe_seuils, retrouves, marker="s", ms=4, color=VERT,
           label="scenarios retrouves")
    d.axvline(SEUIL_COMPTES_PAR_APPAREIL, color=GRIS, ls="--", lw=1.2,
              label=f"seuil retenu = {SEUIL_COMPTES_PAR_APPAREIL}")
    d.set_yscale("symlog")
    d.set_xlabel("Seuil (comptes par appareil)")
    d.set_ylabel("Appareils signales")
    d.set_title("Choix du seuil de detection")
    d.legend(frameon=False, fontsize=8)
    style(d)
    fig.tight_layout()
    fig.savefig(FIG / "graphe_seuils.pdf")
    plt.close(fig)

    # ------------------------------------------------------------------
    # 6. Resultat de la detection, confronte a la verite terrain
    # ------------------------------------------------------------------
    appareils_detectes = {
        d for d, c in comptes_par_appareil.items()
        if len(c) >= SEUIL_COMPTES_PAR_APPAREIL
    }
    collecteurs_detectes = {
        b for b, p in payeurs_par_beneficiaire.items()
        if len(p) >= SEUIL_VIREMENTS_RECUS
    }
    stats["detection"] = {
        "appareil_partage": {
            "injectes": len(injectes),
            "detectes": len(appareils_detectes),
            "retrouves": len(appareils_detectes & injectes),
            "faux_positifs": len(appareils_detectes - injectes),
        },
        "compte_collecteur": {
            "injectes": len(verite["comptes_collecteurs"]),
            "detectes": len(collecteurs_detectes),
            "retrouves": len(collecteurs_detectes & set(verite["comptes_collecteurs"])),
            "faux_positifs": len(collecteurs_detectes - set(verite["comptes_collecteurs"])),
        },
    }

    familles = ["Appareils\npartages", "Comptes\ncollecteurs"]
    cles = ["appareil_partage", "compte_collecteur"]
    injecte = [stats["detection"][k]["injectes"] for k in cles]
    retrouve = [stats["detection"][k]["retrouves"] for k in cles]
    faux = [stats["detection"][k]["faux_positifs"] for k in cles]

    x = range(len(familles))
    largeur = 0.26
    fig, ax = plt.subplots(figsize=(6.2, 2.9))
    b1 = ax.bar([i - largeur for i in x], injecte, largeur, label="injectes", color=GRIS)
    b2 = ax.bar(list(x), retrouve, largeur, label="retrouves", color=VERT)
    b3 = ax.bar([i + largeur for i in x], faux, largeur, label="faux positifs", color=ROUGE)
    for b in (b1, b2, b3):
        ax.bar_label(b, fmt="%d", fontsize=8, padding=2)
    ax.set_xticks(list(x), familles, fontsize=9)
    ax.set_ylabel("Entites")
    ax.set_ylim(0, max(injecte + retrouve + faux) * 1.35)
    ax.set_title("Detection confrontee aux scenarios injectes")
    ax.legend(frameon=False, fontsize=8, ncol=3)
    style(ax)
    fig.tight_layout()
    fig.savefig(FIG / "detection.pdf")
    plt.close(fig)

    # ------------------------------------------------------------------
    (Path(__file__).resolve().parent / "stats.json").write_text(
        json.dumps(stats, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    print("Figures generees :")
    for fichier in sorted(FIG.glob("*.pdf")):
        print(f"   {fichier.name:<22} {fichier.stat().st_size / 1024:.0f} Ko")
    print(f"\nStatistiques : {Path(__file__).resolve().parent / 'stats.json'}")
    print(f"  evenements hors ordre : {stats['evenements_hors_ordre']} "
          f"({stats['part_hors_ordre']} %), dont {stats['au_dela_du_watermark']} "
          "au-dela du watermark de 10 minutes")


if __name__ == "__main__":
    main()
