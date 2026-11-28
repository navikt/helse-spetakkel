# Spetakkel [![Actions Status](https://github.com/navikt/helse-spetakkel/actions/workflows/main.yml/badge.svg)](https://github.com/navikt/helse-spetakkel/actions)

Lager metrikker fra hendelsene på rapiden og gjør dem tilgjengelige for Prometheus.

## Hva appen gjør

- Teller alle hendelser på rapiden, fordelt på hendelsesnavn.
- Teller behov, behov som ikke fikk fullstendig løsning, aktiviteter i aktivitetsloggen, påminnelser, godkjenningsbehov og vurderinger av medlemskap.
- Følger med på hvilken tilstand vedtaksperiodene er i, og hvor mange perioder som står i hver tilstand. Appen lagrer tilstandene i en egen database for å kunne telle dem.
- Sier fra når en vedtaksperiode går i ring mellom de samme tilstandene.

## Integrasjoner

- **Mottar** hendelser fra rapiden.
- **Sender** en melding på rapiden når en vedtaksperiode går i ring. Spammer varsler om det på Slack.
- **Eksponerer** metrikkene på `/metrics`, der Prometheus henter dem.

## Henvendelser

Spørsmål knyttet til koden eller prosjektet kan stilles som issues her på GitHub.

## For NAV-ansatte

Interne henvendelser kan sendes via Slack i kanalen [#helseytelser](https://nav-it.slack.com/archives/CD1KVMPJ6).
