# FlagFix pour Java

Client JVM des **feature flags** et de l’**analytics** FlagFix. Java 17. Jackson lit les réponses. Le transport par défaut est `java.net.http`.

Coordonnées Maven : `sn.pmfix:flagfix-sdk:0.1.0`.

Pour Android, ce JAR ne convient pas (`java.net.http` est absent). Utiliser [sdk-kotlin-flagfix](https://github.com/pmfix-ai/sdk-kotlin-flagfix) et, sur un téléphone, [sdk-android-flagfix](https://github.com/pmfix-ai/sdk-android-flagfix).

## Installer

Le paquet n’est pas encore sur Maven Central. Cloner et installer en local :

```bash
git clone https://github.com/pmfix-ai/sdk-java-flagfix.git
cd sdk-java-flagfix
mvn install
```

```xml
<dependency>
  <groupId>sn.pmfix</groupId>
  <artifactId>flagfix-sdk</artifactId>
  <version>0.1.0</version>
</dependency>
```

```bash
mvn test
```

## Choisir la clé

| Fabrique | Clé | Évaluation |
| --- | --- | --- |
| `FlagFixClient.forServer(serverKey, apiHost)` | server | `POST /api/v1/runtime/evaluate-all` |
| `FlagFixClient.forClient(clientKey, apiHost)` | client | `POST /api/v1/runtime/evaluate-public` |

L’en-tête est `X-FlagFix-Sdk-Key`. `apiHost` et la clé sont obligatoires.

Le port `18080` envoie l’ingest vers `18081`. `Builder.ingestHost` force l’hôte.

## Démarrage

```java
try (FlagFixClient client = FlagFixClient.forServer(
        "ff_development_server-sdk.xxxx",
        "https://api.flagfix.io")) {
    client.start();
    client.identify("user_123", Map.of("plan", "pro"));
    if (client.hasFeature("new_checkout")) {
        client.track("checkout_started", Map.of("productId", "p1"));
    }
    FlagFixClient.ExperimentView view = client.getExperimentFlag("checkout_color", "green");
    client.flush(Duration.ofSeconds(5));
}
```

`close()` appelle `shutdown()` : la file part, les timers s’arrêtent.

`start()` charge les flags. Une erreur réseau ne lève pas : les flags par défaut restent, `diagnostics().lastError()` porte le message.

Le builder règle le reste :

```java
FlagFixClient client = FlagFixClient.builder()
    .sdkKey(serverKey)
    .apiHost("https://api.flagfix.io")
    .mode("server")
    .flushIntervalMs(5_000)   // 0 coupe le timer d'envoi
    .pollIntervalMs(0)        // défaut : 30s en client, 0 en server
    .maxEvents(20)
    .defaultFlags(Map.of("beta_banner", false))
    .timeout(Duration.ofSeconds(10))
    .transport(monTransport)
    .sessionStore(new FileSessionStore(Path.of("/var/lib/flagfix/session.json")))
    .connectivity(new ManualConnectivity(true))
    .build();
```

## Flags

L’évaluation est faite par la gateway.

- `hasFeature(key)` et `hasFeature(key, fallback)` lisent `enabled`.
- `getValue(key)` et `getValue(key, fallback)`. Valeur absente sur un flag présent : le booléen `enabled`.
- `getFlag(key)` retourne la fiche ou `null`.
- `refreshFlags()` envoie `If-None-Match`. Un `304` garde le snapshot.
- `subscribe(listener)` retourne un `Runnable` qui désabonne.
- `defaultFlags` comble les clés absentes.

`hasFeature` et `getValue` n’envoient pas d’exposition.

`identify`, `bindUser` et `reset` oublient l’ETag, reviennent aux défauts et ignorent une évaluation encore en vol. `setTraits` ne vide pas la déduplication d’exposition.

## Expériences

`getExperimentFlag(key)` et `getExperimentFlag(key, fallback)` envoient `$exposure` seulement si `experiment.inExperiment` et `experiment.id` sont présents. Sinon `NOT_IN_EXPERIMENT`.

`trackExperimentExposure(key, details)` a la même condition. `trackExposure(key, details)` expose un flag sans exiger une expérience.

Déduplication jusqu’au prochain `identify`, `bindUser` ou `reset`. Clé `{sujet}:exp:{experimentId}` ou `{identité}:{flagKey}`. Propriétés : `featureKey`, `variant`, `configurationVersion`, `experimentId`, `subjectType` (défaut `USER`), `subjectKey`.

## Analytics

- `track(name, properties)`
- `identify(userId, traits)` envoie `$identify`, ou `IDENTIFY_UNCHANGED`
- `bindUser(userId, traits)` sans événement
- `reset()` crée un nouvel `$device:{uuid}`
- `getIdentity()` lit l’état courant

Ciblage : `userId` s’il existe, sinon `anonymousId`.

## File, disque et connexion

Lot de 20, 256 KiB, plafond 1000 (`QUEUE_FULL`). Flush toutes les 5 secondes, sauf `flushIntervalMs(0)`.

| Situation | Effet |
| --- | --- |
| 202 ou 2xx | retire acceptés, doublons et rejets non rejouables |
| 401 ou 403 | suspend jusqu’à `resume()` |
| 5xx ou erreur réseau | remet le lot en file |
| hors ligne | `flush` ne contacte pas l’ingest et garde la file |
| `track` avant `start` | `NOT_STARTED` |
| nom vide | `INVALID_EVENT` |
| après `shutdown` | `SHUTTING_DOWN` |

Sans `sessionStore`, la file est en mémoire (`MemorySessionStore`). `FileSessionStore` relit l’identité et les événements au `start`.

Sans `connectivity`, l’envoi part toujours (`AlwaysOnline`). `ManualConnectivity` et `setOnline(false)` bloquent l’envoi. `setOnline(true)` relance `flush`.

`diagnostics()` : file, compteurs, suspension, `lastError`, version de configuration.

## Transport

`Builder.transport` reçoit un `HttpTransport` : `exchange(method, url, headers, body)`.

## Ce que cette version ne fait pas

Le fichier garde la file d’analytics et l’identité, pas le dernier snapshot de flags. Pas de SSE. Le cache disque des flags et le SSE restent dans le SDK TypeScript.
