# zmoq

[![Go Reference](https://pkg.go.dev/badge/code.hybscloud.com/zmoq.svg)](https://pkg.go.dev/code.hybscloud.com/zmoq)
[![CI](https://github.com/hayabusa-cloud/zmoq/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/hayabusa-cloud/zmoq/actions/workflows/ci.yml)
[![Benchmarks](https://github.com/hayabusa-cloud/zmoq/actions/workflows/benchmarks.yml/badge.svg?branch=main)](https://github.com/hayabusa-cloud/zmoq/actions/workflows/benchmarks.yml)
[![Coverage](https://codecov.io/gh/hayabusa-cloud/zmoq/branch/main/graph/badge.svg)](https://codecov.io/gh/hayabusa-cloud/zmoq)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

[English](README.md) | [简体中文](README.zh-CN.md) | **Español** | [日本語](README.ja.md) | [Français](README.fr.md)

Media over QUIC en Go puro, diseñado para reducir la latencia y el consumo de energía.

## Descripción general

`zmoq` es una biblioteca de Go para transmitir contenido multimedia y datos en tiempo real a través de QUIC. Implementa el [borrador 23 de Media over QUIC Transport (MOQT)](https://www.ietf.org/archive/id/draft-ietf-moq-transport-23.html).

Una *pista* agrupa bajo un nombre una secuencia de objetos, como fotogramas de vídeo o actualizaciones de estado. En una misma conexión, ambos extremos pueden publicar pistas, descubrirlas y suscribirse a ellas.

Por ejemplo, un reproductor puede incorporarse a una emisión en directo y recuperar fotogramas anteriores por un flujo independiente. Si necesita más tiempo para procesarlos, puede pausar el flujo del historial sin interrumpir la recepción del vídeo en directo.

En Linux, el bucle de eventos de [urex](https://pkg.go.dev/code.hybscloud.com/urex) gestiona la E/S de red mediante `io_uring`. Reanuda el trabajo cuando se produce un evento de transporte, cambia un permiso o vence un plazo. Así, las sesiones inactivas no requieren sondeos periódicos.

[Ejecución local](#ejecución-local) · [Ejecutar un retransmisor](#ejecutar-un-servidor-de-retransmisión) · [Iniciar un servidor](#iniciar-un-servidor-sobre-urex) · [Guías de uso](agents/README.md)

## Instalación

Con Go 1.27 o una versión posterior, ejecuta el siguiente comando en el directorio del módulo de tu aplicación.

```sh
go get code.hybscloud.com/zmoq
```

## Ejecución local

En el [ejemplo local](examples/loopback/main_linux.go), un publicador envía una actualización de estado a un suscriptor. El ejemplo genera un certificado TLS temporal y ejecuta ambos extremos en un mismo proceso con un único socket UDP.

El ejemplo requiere [Linux 6.18 o posterior en amd64 o arm64](#plataformas-compatibles) con `io_uring` habilitado. Ejecútalo desde la raíz del repositorio de `zmoq`.

```sh
GOWORK=off go run ./examples/loopback
```

Cuando el suscriptor recibe el objeto completo, el programa muestra `demo/status: ready`. La pista `status` pertenece al espacio de nombres `demo`. La carga útil de su primer objeto son los cinco bytes de `ready`.

## Suscribirse a una pista

En tu aplicación, `OnReady` recibe una sesión `s`. Úsala para suscribirte a la misma pista.

```go
track := zmoq.Track{Namespace: []string{"demo"}, Name: "status"}
sub, err := s.Subscribe(track)
```

Si `err == nil`, `zmoq` ha aceptado la solicitud localmente. Conserva `sub` para modificar o cancelar la suscripción. Si `Subscribe` devuelve `iox.ErrWouldBlock`, espera a `OnCapacity` para volver a intentarlo.

`OnSubscribed` comunica la decisión del publicador. Si este acepta la solicitud, `OnDone` informa del resultado cuando termina la suscripción.

En un flujo, `OnObject` y `OnEnd` marcan el inicio y el fin de cada objeto. Entre ambas llamadas, `OnData` entrega la carga útil por bloques. Copia los bytes que necesites conservar y devuelve el número de bytes consumidos.

Por ejemplo, si `OnData` recibe `ready` y solo consumes `re`, devuelve `2`. Así se pausa únicamente ese flujo. Cuando tengas espacio, llama a `Delivery.Resume()` en el [bucle de eventos de la sesión](AGENTS.md#ownership) para seguir leyendo los bytes restantes, `ady`.

## Publicar un objeto

El publicador recibe la solicitud de suscripción a `demo/status` en `OnSubscribe`. Para transmitir la pista, acepta la solicitud con `Offer.Accept` y abre un flujo con `Publication.OpenSubgroup`.

En el ejemplo local, el publicador llama a `Subgroup.Send` para enviar `ready` como objeto 0 del grupo 1. El valor devuelto indica si los reintentos corresponden a tu aplicación o a `zmoq`.

| Resultado | Siguiente paso |
| --- | --- |
| `Send` devuelve `iox.ErrWouldBlock` | Esta llamada no genera una notificación de resultado. Conserva la carga útil y, si aún necesitas enviar el objeto, vuelve a enviarlo entero en `OnCapacity`. |
| `Send` devuelve `nil` | Mantén la carga útil intacta hasta recibir la única notificación de resultado. `zmoq` se encarga de completar las escrituras parciales. |
| La función de resultado recibe `(2, err)` con `err != nil` | La capa de transporte local aceptó `re` antes de que terminara el flujo. No vuelvas a enviar esos dos bytes. |

El número de bytes indica el progreso local del envío. Si necesitas confirmar la recepción, solicita un acuse de recibo en la capa de aplicación.

La [guía de entrega](agents/delivery.md) explica el ciclo de vida de los flujos y los reintentos. El [ejemplo de actualización de estado](agents/status.md) muestra cómo gestionar un cambio de permisos durante el envío de `ready`.

## Recuperar objetos anteriores

En una pista, el identificador de grupo y el de objeto permiten localizar cada objeto. Si el publicador conserva un historial, puedes solicitar un intervalo con `Fetch`. Por ejemplo, el filtro `Between` de la siguiente solicitud selecciona los objetos del 0 al 9 del grupo 7, ambos extremos incluidos.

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

Comprueba `err` como en `Subscribe`. En `OnFetch`, el publicador acepta la solicitud con `Offer.AcceptFetch` o la rechaza con `Offer.Reject`.

Los objetos de `history` se reciben mediante las mismas funciones que los objetos en directo. Los datos pueden llegar antes de que el publicador responda. Trata cada objeto como provisional hasta que `OnSubscribed` confirme la aceptación de la solicitud y `OnEnd` indique que el objeto se recibió sin errores. `OnDone` señala el fin de la solicitud aceptada.

Para [combinar el historial y la entrega en directo](agents/history.md) en una sola suscripción, configura `Options.Fill` al llamar a `SubscribeWith`.

## Ejecutar un servidor de retransmisión

Cuando varios suscriptores siguen la misma pista, un [retransmisor](agents/relay.md) les permite compartir una sola suscripción por publicador. Cada suscriptor tiene su propia cola de tamaño limitado. El retransmisor reenvía las solicitudes de objetos anteriores al publicador sin almacenar el contenido en caché.

Para iniciar el [servidor de ejemplo](cmd/zmoqd) desde la raíz del repositorio, proporciona un certificado y una clave privada en formato PEM.

```sh
GOWORK=off go run ./cmd/zmoqd -cert server.crt -key server.key
```

De forma predeterminada, `zmoqd` escucha en `127.0.0.1:4433` y utiliza la ruta `/live`. Todos los clientes conectados pueden publicar pistas y suscribirse a ellas en el espacio de nombres `demo`. Si el servidor escucha en una dirección que no sea de bucle local, debes indicar `-client-ca` para verificar los certificados de los clientes.

Si necesitas redundancia, admite dos publicadores por pista con `-publishers 2` o asigna el valor `2` a `relay.Options.Publishers` en Go. El retransmisor descarta los duplicados recientes y mantiene abiertas las suscripciones mientras quede otro publicador disponible.

## Iniciar un servidor sobre urex

Para ofrecer pistas directamente desde una aplicación en Go, usa la [integración con QUIC nativo](native), que ejecuta [zqic](https://pkg.go.dev/code.hybscloud.com/zqic) en el bucle de eventos de `urex`. Configura el certificado del servidor en `cfg.TLS` y define `cfg.Session.Handler.OnSubscribe` para atender las solicitudes de suscripción.

Por ejemplo, en `func serve(ctx context.Context, cfg native.Config) error`, el siguiente código vincula un socket UDP a `127.0.0.1:4433`, prepara el servidor para aceptar una conexión y pone en marcha el bucle de eventos.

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

Cuando `BindFD` se completa con éxito, el entorno de ejecución se hace cargo del socket. Llama a `Prepare` una vez por conexión. La [guía de sesiones](agents/session.md) explica cómo iniciar una conexión, aceptar conexiones adicionales y cerrar la sesión.

## Plataformas compatibles

El núcleo del protocolo y el [retransmisor](relay) son paquetes portátiles de Go. Las integraciones con QUIC nativo y WebTransport requieren Linux 6.18 o posterior en amd64 o arm64 con `io_uring` habilitado. La compilación predeterminada para arm64 requiere FEAT_LSE2.

Ambas integraciones admiten flujos de subgrupo y datagramas sin garantía de entrega.

- QUIC nativo utiliza TLS 1.3 con ALPN `moqt-23`. Ambos extremos deben negociar QUIC DATAGRAM, incluso si las pistas solo usan flujos. Antes del despliegue, [verifica las actualizaciones de solicitudes en ambos sentidos](agents/verification.md#native-interoperability) con el otro extremo.
- La [integración experimental con WebTransport](webtransport) negocia `moqt-23` sobre el borrador 17 de WebTransport mediante [zh3](https://pkg.go.dev/code.hybscloud.com/zh3). Rechaza las suscripciones que requieren un plazo de entrega para el subgrupo tras FIN.

[Contratos de la API](AGENTS.md) · [Medición del rendimiento y del consumo de energía](BENCHMARKS.md)

## Licencia

[MIT](LICENSE)

©2026 [Hayabusa Cloud Co., Ltd.](https://code.hybscloud.com)
