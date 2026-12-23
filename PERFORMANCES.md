# Performances

Comparaison de nats-blood avec le serveur Go, mise à jour à chaque étape du projet.
Dernière mise à jour : 23 décembre 2026, étape 2 (authentification, configuration, limites, monitoring).

Chaque case donne la médiane, puis le minimum et le maximum entre parenthèses. Au-dessus de ×1 dans la
dernière colonne, Blood est plus rapide.

Quand les deux plages se recouvrent largement, l'écart n'est pas significatif. Les clients tournent sur la
même machine que le serveur et prennent l'essentiel du processeur : ces chiffres comparent deux serveurs
sous la même charge, ils ne donnent le maximum d'aucun des deux.

## Étape 2, Linux, en clair

### Débit

En milliers de messages livrés par seconde, ou publiés pour la publication seule.

| Cas | Taille | Go | Blood | Blood / Go |
|---|---|---|---|---|
| Publication seule | 16 o | 3 749 (2 579–4 007) | 5 751 (5 344–6 438) | ×1,53 |
| Publication seule | 128 o | 2 773 (1 630–3 203) | 3 887 (2 563–3 926) | ×1,40 |
| Publication seule | 4 Kio | 379 (273–432) | 331 (286–361) | ×0,88 |
| 1 vers 1 | 16 o | 1 095 (924–1 360) | 1 782 (1 285–2 493) | ×1,63 |
| 1 vers 1 | 128 o | 841 (587–1 135) | 1 772 (1 142–2 072) | ×2,11 |
| 1 vers 1 | 4 Kio | 181 (159–194) | 200 (136–215) | ×1,11 |
| 1 vers 8 | 16 o | 2 459 (1 391–2 574) | 3 958 (2 893–4 616) | ×1,61 |
| 1 vers 8 | 128 o | 1 331 (1 323–1 811) | 2 701 (2 200–3 468) | ×2,03 |
| 1 vers 8 | 4 Kio | 347 (168–406) | 359 (209–406) | ×1,04 |
| 4 vers 4 | 16 o | 2 568 (1 320–2 909) | 2 992 (2 122–4 126) | ×1,17 |
| 4 vers 4 | 128 o | 1 679 (1 103–1 800) | 2 237 (1 802–2 883) | ×1,33 |
| 4 vers 4 | 4 Kio | 232 (90–319) | 303 (243–340) | ×1,31 |

### Requête-réponse

En requêtes par seconde.

| Cas | Taille | Go | Blood | Blood / Go |
|---|---|---|---|---|
| 1 appelant | 16 o | 2 058 (1 728–2 409) | 3 113 (2 614–3 462) | ×1,51 |
| 1 appelant | 128 o | 2 306 (1 442–2 481) | 3 109 (2 848–3 510) | ×1,35 |
| 1 appelant | 4 Kio | 2 061 (1 388–2 504) | 3 066 (2 580–3 149) | ×1,49 |
| 16 appelants | 16 o | 16 832 (13 604–23 743) | 25 475 (21 791–28 609) | ×1,51 |
| 16 appelants | 128 o | 15 348 (12 120–22 986) | 28 775 (22 542–29 456) | ×1,87 |
| 16 appelants | 4 Kio | 13 347 (11 492–18 802) | 20 957 (17 128–22 505) | ×1,57 |

Délais en microsecondes, médiane des cinq passes. Le maximum tient à un seul message par passe et varie
beaucoup.

| Cas | Taille | p50 Go | p50 Blood | p99 Go | p99 Blood | max Go | max Blood |
|---|---|---|---|---|---|---|---|
| 1 appelant | 16 o | 433 | 294 | 2 306 | 1 067 | 5 045 | 3 838 |
| 1 appelant | 128 o | 411 | 300 | 663 | 1 041 | 2 752 | 2 598 |
| 1 appelant | 4 Kio | 473 | 309 | 830 | 689 | 2 216 | 1 873 |
| 16 appelants | 16 o | 803 | 502 | 3 236 | 2 910 | 9 921 | 13 203 |
| 16 appelants | 128 o | 818 | 487 | 3 161 | 2 183 | 7 028 | 8 886 |
| 16 appelants | 4 Kio | 924 | 647 | 4 363 | 2 649 | 10 405 | 6 207 |

## Étape 2, Linux, avec permissions

Un utilisateur avec `deny: "secret.>"` en publication et en abonnement. Trois passes de 400 ms seulement,
donc moins fiable. En milliers de messages livrés par seconde.

| Cas | Taille | Go | Blood | Blood / Go |
|---|---|---|---|---|
| 1 vers 1 | 16 o | 824 (655–874) | 2 152 (890–2 382) | ×2,61 |
| 1 vers 1 | 128 o | 763 (548–801) | 1 523 (763–1 664) | ×1,99 |
| 1 vers 1 | 4 Kio | 99 (94–108) | 141 (107–206) | ×1,42 |
| 1 vers 8 | 16 o | 2 114 (2 031–2 274) | 4 348 (2 574–4 872) | ×2,06 |
| 1 vers 8 | 128 o | 1 467 (1 449–1 787) | 2 388 (2 374–3 620) | ×1,63 |
| 1 vers 8 | 4 Kio | 284 (143–311) | 226 (202–344) | ×0,79 |

## TLS

À mesurer une fois le chiffrement terminé.

Essai isolé, avant l'intégration : le déchiffrement seul traite environ 2,6 Go/s, et une connexion coûte au
serveur environ 0,13 ms avec une clé P-256 ou Ed25519, 3 ms avec une clé RSA 2048.

## Historique

Même cas à chaque étape : 1 vers 1, 128 octets, Linux, en milliers de messages par seconde. La charge de la
machine change d'une fois à l'autre : seul le rapport avec Go se compare.

| Étape | Go | Blood | Blood / Go |
|---|---|---|---|
| 1. Noyau | 600 | 905 | ×1,51 |
| 2. Authentification, configuration, monitoring | 841 | 1 772 | ×2,11 |

## Comment mesurer

- Machine : Intel Core i7-6700K, 8 fils, 32 Go ; Linux 6.6 sous WSL 2.
- Serveur Go : nats-server, commit `a46044961`.
- Cinq passes de 700 ms par cas, les deux serveurs l'un après l'autre à chaque passe, sans autre travail
  lourd sur la machine.

```
cd conformance
go run ./cmd/bench -server /chemin/du/serveur -time 700ms
```
