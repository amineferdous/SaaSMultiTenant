#!/usr/bin/env python3
"""Génère le graphe utilisateurs–rôles–ressources d'un SaaS multi-tenant (Partie 6).

Sommets (vertices.jsonl) : id, tenant_id, type (user | role | resource), name, attribute
Arêtes  (edges.jsonl)    : src, dst, relationship, tenant_id, weight
    HAS_ROLE   user -> role       (rôle attribué)
    CAN_ACCESS role -> resource   (droit accordé au rôle)
    ACCESSED   user -> resource   (accès observé dans les journaux, weight = nombre d'accès)

Identifiants stables et sans collision entre entreprises clientes : ils sont préfixés par le
tenant (« T01:user:0007 »), si bien que deux tenants ne partagent jamais un identifiant.

Anomalies injectées volontairement (vérité terrain écrite dans injected_anomalies.json) :
    - cumul de rôles : un utilisateur de T01 reçoit 6 rôles ;
    - ressource très accédée : une API d'export de T02 est utilisée par ~70 % des utilisateurs ;
    - liens inter-tenant : 2 arêtes relient un tenant à un autre ;
    - accès hors droits : 3 accès à des ressources qu'aucun rôle de l'utilisateur n'autorise.

Usage : python data/generate_graph.py --seed 7 --out data/graph
"""
import argparse
import json
import os
import random

TENANTS = {  # tenant_id : (nom, utilisateurs, ressources)
    "T01": ("Atlas Retail", 120, 60),
    "T02": ("Borealis Health", 80, 40),
    "T03": ("Cobalt Logistics", 50, 30),
}
ROLES = {  # rôle : (nombre de ressources autorisées, poids d'attribution)
    "admin": (25, 0.03), "ops": (14, 0.10), "developer": (10, 0.25), "analyst": (8, 0.22),
    "support": (6, 0.18), "billing": (4, 0.08), "auditor": (12, 0.04), "readonly": (5, 0.10),
}
KINDS = ["database", "bucket", "api", "dashboard", "queue"]
DEPTS = ["engineering", "sales", "finance", "support", "operations", "marketing"]


def generate(seed):
    r = random.Random(seed)
    vertices, edges, injected = [], [], []
    roles_of, grants = {}, {}

    for t, (tname, n_users, n_res) in TENANTS.items():
        users = [f"{t}:user:{i:04d}" for i in range(1, n_users + 1)]
        resources = [f"{t}:res:{i:03d}" for i in range(1, n_res + 1)]
        roles = [f"{t}:role:{name}" for name in ROLES]
        for u in users:
            vertices.append({"id": u, "tenant_id": t, "type": "user",
                             "name": u.split(":")[-1], "attribute": r.choice(DEPTS)})
        for res in resources:
            vertices.append({"id": res, "tenant_id": t, "type": "resource",
                             "name": f"{r.choice(KINDS)}-{res.split(':')[-1]}",
                             "attribute": r.choices(["low", "medium", "high"], [5, 3, 2])[0]})
        for ro in roles:
            vertices.append({"id": ro, "tenant_id": t, "type": "role",
                             "name": ro.split(":")[-1], "attribute": tname})

        # CAN_ACCESS : chaque rôle autorise un sous-ensemble de ressources
        for ro in roles:
            k = min(ROLES[ro.split(":")[-1]][0], n_res)
            grants[ro] = r.sample(resources, k)
            for res in grants[ro]:
                edges.append({"src": ro, "dst": res, "relationship": "CAN_ACCESS", "tenant_id": t, "weight": 1})

        # HAS_ROLE : 1 ou 2 rôles par utilisateur
        weights = [ROLES[ro.split(":")[-1]][1] for ro in roles]
        for u in users:
            n = 1 if r.random() < 0.7 else 2
            chosen = set()
            while len(chosen) < n:
                chosen.add(r.choices(roles, weights)[0])
            roles_of[u] = sorted(chosen)

        # anomalie 1 : cumul de rôles (T01)
        if t == "T01":
            u = f"{t}:user:0007"
            roles_of[u] = sorted(r.sample(roles, 6))
            injected.append({"rule": "R1_cumul_roles", "entity_id": u, "tenant_id": t})
        for u, rs in roles_of.items():
            if u.startswith(t):
                for ro in rs:
                    edges.append({"src": u, "dst": ro, "relationship": "HAS_ROLE", "tenant_id": t, "weight": 1})

        # ACCESSED : accès observés parmi les ressources autorisées (popularité non uniforme)
        for u in users:
            allowed = sorted({res for ro in roles_of[u] for res in grants[ro]})
            for res in r.sample(allowed, max(1, int(len(allowed) * r.uniform(0.2, 0.6)))):
                edges.append({"src": u, "dst": res, "relationship": "ACCESSED", "tenant_id": t,
                              "weight": int(r.paretovariate(1.5) * 3)})

        # anomalie 2 : ressource très accédée (T02) — droit accordé à tous les rôles puis accès massif
        if t == "T02":
            hot = f"{t}:res:005"
            for ro in roles:
                if hot not in grants[ro]:
                    grants[ro].append(hot)
                    edges.append({"src": ro, "dst": hot, "relationship": "CAN_ACCESS", "tenant_id": t, "weight": 1})
            already = {e["src"] for e in edges if e["dst"] == hot and e["relationship"] == "ACCESSED"}
            for u in r.sample(users, int(0.7 * len(users))):
                if u not in already:
                    edges.append({"src": u, "dst": hot, "relationship": "ACCESSED", "tenant_id": t,
                                  "weight": r.randint(5, 40)})
            injected.append({"rule": "R2_ressource_tres_accedee", "entity_id": hot, "tenant_id": t})

        # anomalie 4 : accès hors droits (une par tenant)
        u = r.choice(users)
        allowed = {res for ro in roles_of[u] for res in grants[ro]}
        res = r.choice([x for x in resources if x not in allowed])
        edges.append({"src": u, "dst": res, "relationship": "ACCESSED", "tenant_id": t, "weight": 1})
        injected.append({"rule": "R4_acces_hors_droits", "entity_id": f"{u}->{res}", "tenant_id": t})

    # anomalie 3 : liens inter-tenant (non autorisés dans un SaaS multi-tenant)
    for src, dst, rel in [("T03:user:0012", "T01:role:admin", "HAS_ROLE"),
                          ("T02:user:0003", "T01:res:010", "ACCESSED")]:
        edges.append({"src": src, "dst": dst, "relationship": rel, "tenant_id": src[:3], "weight": 1})
        injected.append({"rule": "R3_lien_inter_tenant", "entity_id": f"{src}->{dst}", "tenant_id": src[:3]})
    return vertices, edges, injected


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--seed", type=int, default=7)
    p.add_argument("--out", default=os.path.join(os.path.dirname(os.path.abspath(__file__)), "graph"))
    a = p.parse_args()
    vertices, edges, injected = generate(a.seed)
    os.makedirs(a.out, exist_ok=True)
    for name, rows in [("vertices.jsonl", vertices), ("edges.jsonl", edges)]:
        with open(os.path.join(a.out, name), "w", encoding="utf-8") as f:
            f.writelines(json.dumps(x, ensure_ascii=False) + "\n" for x in rows)
    with open(os.path.join(a.out, "injected_anomalies.json"), "w", encoding="utf-8") as f:
        json.dump(injected, f, indent=1)
    print(f"{len(vertices)} sommets, {len(edges)} arêtes, {len(injected)} anomalies injectées -> {a.out}")


if __name__ == "__main__":
    main()
