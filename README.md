# fsm-plugin-websocket

Pont WebSocket pour le [Factorio Server Manager](https://github.com/YetAnotherRandomProject/FactorioServerManager) :
expose l'API des plugins sur une WebSocket. Un programme qui tourne ailleurs (un bot Discord, un
tableau de bord, un script sur un autre serveur…) s'y connecte et se comporte comme un plugin, dans
le langage de son choix.

## Installation

Dans le manager : installer `YetAnotherRandomProject/fsm-plugin-websocket`
(`POST /api/plugins/install {"repo": "YetAnotherRandomProject/fsm-plugin-websocket"}`), régler le
**jeton d'accès** (`token`), puis activer le plugin.

## Connexion

```
wss://<manager>/api/ext/websocket/
Authorization: Bearer <jeton>
```

ou `wss://<manager>/api/ext/websocket/?token=<jeton>` quand le client ne peut pas poser d'en-tête
(le jeton apparaît alors dans les journaux du proxy : préférez l'en-tête).

Refus : 401 jeton invalide, 403 aucun jeton configuré, 429 trop de clients (réglage `max_clients`).

## Protocole

Le même JSON-RPC 2.0 qu'un plugin `process` (voir
[docs/PLUGINS.md](https://github.com/YetAnotherRandomProject/FactorioServerManager/blob/master/docs/PLUGINS.md)),
un objet JSON par message texte :

1. Le pont envoie la requête `initialize` ; répondre, avec les abonnements si besoin :
   `{"jsonrpc":"2.0","id":1,"result":{"subscribe":["manager.*","game.rocket_launched"]}}`.
2. Le client appelle les méthodes du manager (`game.chat`, `storage.get`, `saves.backup`…) et reçoit
   `event`, `command`, `hook` et `service` comme un plugin.

```js
const ws = new WebSocket("wss://manager.example/api/ext/websocket/?token=…");
ws.onmessage = (m) => {
  const msg = JSON.parse(m.data);
  if (msg.method === "initialize") ws.send(JSON.stringify({ jsonrpc: "2.0", id: msg.id, result: { subscribe: ["manager.player_*"] } }));
  if (msg.method === "event") console.log(msg.params.name, msg.params.data);
};
```

## Ce qu'il faut savoir

- Tous les clients partagent l'identité du pont : son stockage, ses events (`plugin.websocket.<nom>`)
  et son journal. Chaque client a ses propres abonnements.
- Une commande de chat (`commands.register`) ou un service (`services.register`) appartient au client
  qui l'a enregistré, et disparaît à sa déconnexion.
- Hooks : le pont transmet le hook à chaque client abonné et l'annule si l'un d'eux annule. Les
  clients ont 1,5 s pour répondre.
- Non disponibles à travers le pont : `settings.get` (renvoie `{}` : les réglages du pont contiennent
  son jeton), `http.*` et `ws.*`.
- Le pont relaie toutes les autres méthodes, Lua comprise (`game.rcon`) : le jeton donne le contrôle
  complet du serveur. Gardez-le secret.

## Développement

Créé depuis [fsm-plugin-base](https://github.com/YetAnotherRandomProject/fsm-plugin-base) : `src/fsm.rs`
est le client de l'API, `src/main.rs` le pont. Une release se publie avec un tag `vX.Y.Z`.
