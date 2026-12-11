# fsm-plugin-base

Modèle de plugin pour le [Factorio Server Manager](https://github.com/YetAnotherRandomProject/FactorioServerManager).
Un plugin est un programme indépendant, avec tous les droits, qui parle au manager à travers son API
(JSON-RPC sur stdin/stdout). Référence complète : [docs/PLUGINS.md](https://github.com/YetAnotherRandomProject/FactorioServerManager/blob/master/docs/PLUGINS.md).

## Créer un plugin

```sh
gh repo create <compte>/fsm-plugin-<nom> --template YetAnotherRandomProject/fsm-plugin-base --public --clone
```

ou bouton **Use this template** sur GitHub. Au premier push, le workflow **Initialisation** remplit
`plugin.json` : l'identifiant vient du nom du dépôt (`fsm-plugin-bienvenue` donne `bienvenue`).

Ensuite :

1. écrire la logique dans `src/main.rs` (le client de l'API est dans `src/fsm.rs`) ;
2. décrire les réglages dans `plugin.json` (`settings`) ;
3. publier : `git tag v1.0.0 && git push origin v1.0.0`. Le workflow **Release** construit le plugin pour
   Linux x86_64 et aarch64 et attache `<id>-1.0.0.zip` à la release ;
4. dans le manager : **Plugins > Installer** avec `<compte>/fsm-plugin-<nom>`, ou
   `POST /api/plugins/install {"repo": "<compte>/fsm-plugin-<nom>"}`, puis activer le plugin.

## L'exemple

- Message de bienvenue à chaque connexion (réglage `greeting`, avec `{player}` et `{count}`).
- Commande de chat `!hello`.
- Compteur de connexions par joueur, dans le stockage du plugin.
- Réglage `block_stop_with_players` : refuse l'arrêt demandé depuis l'interface tant que des joueurs
  sont connectés (hook `manager.before_stop`).
- Route HTTP `GET /api/ext/<id>/stats`, réservée aux modérateurs et plus : les compteurs en JSON.
  Un plugin peut monter ses propres routes HTTP et WebSocket (`http.register`) ; `fsm.rs` fournit
  aussi `send` (appel sans attente), `ws_send` et `next_timeout` pour les plugins qui gèrent
  plusieurs choses à la fois.

## Autre langage

Le binaire peut être écrit dans n'importe quel langage : il suffit que `plugin.json` pointe vers un
exécutable (`main`, avec `{arch}` remplacé par `x86_64` ou `aarch64`) qui lit et écrit des lignes JSON.
L'image Docker du manager ne contient ni Python ni Node : privilégiez un binaire autonome.

## Tester en local

```sh
cargo build
printf '%s\n' '{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"settings":{}}}' | cargo run
```
