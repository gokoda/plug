# Changelog

All notable changes to `github.com/gokoda/plug/events`. Versions follow [semantic versioning](https://semver.org); before v1, a minor version may change the API.

## v0.1.0 (2026-12-07)

First release.

- `Topic(name, codec, events...)` declares a topic, its codec and the events published to it; `New` builds a `*Catalog` and `Module` provides it to a gokoda service as its `event.Encoder`, `event.Decoder` and `event.Router`.
- `JSON()` and `Proto(encode, decode)` codecs; `ErrSkip` drops an event without failing.
- Messages carry a `content-type` header naming the encoding.
- Requires core v0.4.0.
