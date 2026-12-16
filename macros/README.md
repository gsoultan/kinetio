# kinetio-macros

The `#[kinetio::main]` and `#[kinetio::test]` attribute macros for
[kinetio](https://crates.io/crates/kinetio), written on `proc_macro` alone
(no `syn`, no `quote`).

Don't depend on this crate directly: use kinetio, which re-exports these
macros under its default `macros` feature.

```rust
#[kinetio::main]
async fn main() {
    // ...
}
```

## License

Licensed under either of [Apache License, Version 2.0](LICENSE-APACHE) or
[MIT license](LICENSE-MIT) at your option.
