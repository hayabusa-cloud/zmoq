# zmoq

[![Go Reference](https://pkg.go.dev/badge/code.hybscloud.com/zmoq.svg)](https://pkg.go.dev/code.hybscloud.com/zmoq)
[![CI](https://github.com/hayabusa-cloud/zmoq/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/hayabusa-cloud/zmoq/actions/workflows/ci.yml)
[![Benchmarks](https://github.com/hayabusa-cloud/zmoq/actions/workflows/benchmarks.yml/badge.svg?branch=main)](https://github.com/hayabusa-cloud/zmoq/actions/workflows/benchmarks.yml)
[![Coverage](https://codecov.io/gh/hayabusa-cloud/zmoq/branch/main/graph/badge.svg)](https://codecov.io/gh/hayabusa-cloud/zmoq)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

[English](README.md) | [简体中文](README.zh-CN.md) | [Español](README.es.md) | [日本語](README.ja.md) | **Français**

Media over QUIC en Go pur, conçu pour réduire la latence et la consommation d’énergie.

## Présentation

`zmoq` est une bibliothèque Go pour diffuser des contenus multimédias et des données en temps réel sur QUIC. Elle implémente la [version 23 du projet de spécification Media over QUIC Transport (MOQT)](https://www.ietf.org/archive/id/draft-ietf-moq-transport-23.html).

Une *piste* regroupe sous un même nom une suite d’objets, par exemple des images vidéo ou des mises à jour d’état. Sur une même connexion, chaque pair peut publier ses propres pistes, découvrir celles de l’autre pair et s’y abonner.

Par exemple, un lecteur vidéo peut rejoindre une diffusion en direct et récupérer des images antérieures sur un flux distinct. S’il lui faut plus de temps pour les traiter, il peut suspendre le flux d’historique sans interrompre le direct.

Sous Linux, la boucle d’événements d’[urex](https://pkg.go.dev/code.hybscloud.com/urex) utilise `io_uring` pour les entrées et sorties réseau. Elle reprend le traitement lors d’un événement de transport, d’un changement d’autorisation ou à l’expiration d’un délai. Les sessions inactives ne nécessitent donc aucune interrogation périodique.

[Exécution locale](#exécution-locale) · [Démarrer un relais](#démarrer-un-relais) · [Démarrer un serveur](#démarrer-un-serveur-sur-urex) · [Guides d’utilisation](agents/README.md)

## Installation

Avec Go 1.27 ou une version ultérieure, exécutez la commande suivante dans le répertoire du module de votre application.

```sh
go get code.hybscloud.com/zmoq
```

## Exécution locale

Dans l’[exemple en boucle locale](examples/loopback/main_linux.go), un diffuseur envoie une mise à jour d’état à un abonné. L’exemple génère un certificat TLS temporaire et exécute les deux pairs dans un même processus, avec un seul socket UDP.

L’exemple nécessite [Linux 6.18 ou une version ultérieure sur amd64 ou arm64](#plateformes-prises-en-charge) avec `io_uring` activé. Lancez-le depuis la racine du dépôt `zmoq`.

```sh
GOWORK=off go run ./examples/loopback
```

Une fois que l’abonné a reçu l’objet en entier, le programme affiche `demo/status: ready`. La piste `status` appartient à l’espace de noms `demo`. La charge utile du premier objet est constituée des cinq octets de `ready`.

## S’abonner à une piste

Dans votre application, `OnReady` reçoit une session `s`. Utilisez-la pour vous abonner à la même piste.

```go
track := zmoq.Track{Namespace: []string{"demo"}, Name: "status"}
sub, err := s.Subscribe(track)
```

Si `err == nil`, `zmoq` a accepté la demande localement. Conservez `sub` pour modifier ou annuler l’abonnement. Si `Subscribe` renvoie `iox.ErrWouldBlock`, attendez `OnCapacity` avant de réessayer.

`OnSubscribed` indique la décision du diffuseur. Si la demande est acceptée, `OnDone` en communique le résultat à la fin de l’abonnement.

Sur un flux, `OnObject` et `OnEnd` marquent le début et la fin de chaque objet. Entre ces deux appels, `OnData` transmet la charge utile par blocs. Copiez les octets à conserver et renvoyez le nombre d’octets consommés.

Par exemple, si `OnData` reçoit `ready` et que vous ne consommez que `re`, renvoyez `2`. Seul ce flux est alors suspendu. Dès que vous avez de la place, appelez `Delivery.Resume()` sur la [boucle d’événements de la session](AGENTS.md#ownership) pour lire la suite, `ady`.

## Publier un objet

Le diffuseur reçoit la demande d’abonnement à `demo/status` dans `OnSubscribe`. Pour diffuser la piste, acceptez la demande avec `Offer.Accept`, puis ouvrez un flux avec `Publication.OpenSubgroup`.

Dans l’exemple en boucle locale, le diffuseur utilise `Subgroup.Send` pour envoyer `ready` en tant qu’objet 0 du groupe 1. La valeur de retour indique si la reprise incombe à votre application ou à `zmoq`.

| Résultat | Marche à suivre |
| --- | --- |
| `Send` renvoie `iox.ErrWouldBlock` | Aucun rappel de résultat ne suivra cet appel. Conservez la charge utile et, si l’envoi est toujours nécessaire, réessayez d’envoyer l’objet entier dans `OnCapacity`. |
| `Send` renvoie `nil` | Gardez la charge utile intacte jusqu’à l’unique rappel de résultat. `zmoq` reprend les écritures partielles. |
| Le rappel reçoit `(2, err)` avec `err != nil` | La couche de transport locale a accepté `re` avant la fin du flux. Ne renvoyez pas ces deux octets. |

Le nombre d’octets indique la progression de l’envoi local. Pour confirmer la réception, utilisez un accusé de réception au niveau de l’application.

Le [guide de transmission](agents/delivery.md) décrit le cycle de vie des flux et les règles de reprise. L’[exemple de mise à jour d’état](agents/status.md) montre comment gérer un changement d’autorisation pendant l’envoi de `ready`.

## Récupérer des objets antérieurs

Sur une piste, un objet se repère par son identifiant de groupe et son identifiant d’objet. Si le diffuseur conserve un historique, `Fetch` permet de demander une plage d’objets. Par exemple, le filtre `Between` ci-dessous sélectionne les objets 0 à 9 du groupe 7, bornes incluses.

```go
history, err := s.Fetch(track, zmoq.Options{
	Priority: 128,
	Filter: zmoq.Filter{
		Mode:  zmoq.Between,
		Start: zmoq.Location{Group: 7, Object: 0},
		End:   zmoq.Location{Group: 7, Object: 9},
	},
})
```

Vérifiez `err` comme pour `Subscribe`. Dans `OnFetch`, le diffuseur accepte la demande avec `Offer.AcceptFetch` ou la refuse avec `Offer.Reject`.

Les objets de `history` arrivent par les mêmes fonctions de rappel que ceux du direct. Les données peuvent précéder la réponse du diffuseur. Considérez chaque objet comme provisoire jusqu’à ce que `OnSubscribed` confirme l’acceptation de la demande et que `OnEnd` indique que l’objet a bien été reçu. `OnDone` signale la fin de la demande acceptée.

Pour [combiner l’historique et le direct](agents/history.md) dans un même abonnement, définissez `Options.Fill` lors de l’appel à `SubscribeWith`.

## Démarrer un relais

Lorsque plusieurs abonnés suivent la même piste, un [relais](agents/relay.md) leur permet de partager un unique abonnement en amont par diffuseur. Chaque abonné dispose d’une file d’attente de taille limitée. Le relais transmet les demandes d’historique au diffuseur sans mettre les contenus en cache.

Pour lancer le [serveur relais fourni en exemple](cmd/zmoqd) depuis la racine du dépôt, indiquez un certificat et une clé privée au format PEM.

```sh
GOWORK=off go run ./cmd/zmoqd -cert server.crt -key server.key
```

Par défaut, `zmoqd` écoute sur `127.0.0.1:4433` et utilise le chemin `/live`. Tous les pairs connectés peuvent publier des pistes dans l’espace de noms `demo` et s’y abonner. En dehors de la boucle locale, l’option `-client-ca` est obligatoire pour vérifier les certificats des clients.

Pour assurer la redondance, autorisez deux diffuseurs par piste avec `-publishers 2` ou attribuez la valeur `2` à `relay.Options.Publishers` en Go. Le relais élimine les doublons récents et maintient les abonnements tant qu’un autre diffuseur reste disponible.

## Démarrer un serveur sur urex

Pour diffuser des pistes directement depuis une application Go, utilisez le [module QUIC natif](native). Il exécute [zqic](https://pkg.go.dev/code.hybscloud.com/zqic) sur la boucle d’événements d’`urex`. Configurez le certificat du serveur dans `cfg.TLS` et définissez `cfg.Session.Handler.OnSubscribe` pour traiter les demandes d’abonnement.

Par exemple, dans `func serve(ctx context.Context, cfg native.Config) error`, le code suivant associe un socket UDP à `127.0.0.1:4433`, prépare le serveur à accepter une connexion et démarre la boucle d’événements.

```go
b, err := native.NewBinding(native.Options{Connections: 1})
if err != nil {
	return err
}
handler := urex.Apply(urex.NoopHandler{}, b.Middleware())
opts := urex.DefaultRuntimeOptions()
opts.Options = append(opts.Options, func(o *uring.Options) {
	o.Entries = uring.EntriesPico
	o.LockedBufferMem = 1 << 18
})
rt, err := urex.NewRuntime(handler, opts)
if err != nil {
	return err
}
defer rt.Shutdown()

socket, err := sock.ListenUDP4(&sock.UDPAddr{IP: sock.IPv4LoopBack, Port: 4433})
if err != nil {
	return err
}
if err := b.BindFD(socket.FD().Raw()); err != nil {
	_ = socket.Close()
	return err
}

cfg.Server = true
opening, err := b.Prepare(cfg)
if err != nil {
	return err
}
if err := b.Accept(opening); err != nil {
	_ = opening.Close()
	return err
}
return rt.Run(ctx)
```

Dès que `BindFD` réussit, l’environnement d’exécution prend en charge le socket. Appelez `Prepare` une fois par connexion. Le [guide des sessions](agents/session.md) explique comment établir une connexion, en accepter d’autres et fermer la session.

## Plateformes prises en charge

Le cœur du protocole et le [relais](relay) sont des paquets Go portables. Les modules QUIC natif et WebTransport nécessitent Linux 6.18 ou une version ultérieure sur amd64 ou arm64 avec `io_uring` activé. Sur arm64, les binaires compilés avec les options par défaut nécessitent FEAT_LSE2.

Les deux modules prennent en charge les flux de sous-groupes et les datagrammes sans garantie de livraison.

- QUIC natif utilise TLS 1.3 avec l’identifiant ALPN `moqt-23`. Les deux pairs doivent négocier QUIC DATAGRAM, même pour les pistes qui utilisent uniquement des flux. Avant le déploiement, [vérifiez les mises à jour des requêtes dans les deux sens](agents/verification.md#native-interoperability) avec le pair distant.
- Le [module WebTransport expérimental](webtransport) négocie `moqt-23` via [zh3](https://pkg.go.dev/code.hybscloud.com/zh3) sur la version 17 du projet de spécification WebTransport. Il refuse les abonnements qui imposent un délai de livraison du sous-groupe après FIN.

[Contrats de l’API](AGENTS.md) · [Mesure des performances et de la consommation d’énergie](BENCHMARKS.md)

## Licence

[MIT](LICENSE)

©2026 [Hayabusa Cloud Co., Ltd.](https://code.hybscloud.com)
