//! `#[kinetio::main]` and `#[kinetio::test]`.
//!
//! Both turn an `async fn` into a plain `fn` whose body runs on a kinetio
//! runtime. They work on raw token trees, so the crate needs neither `syn`
//! nor `quote` and adds almost nothing to build time.
//!
//! Arguments:
//! - none: the body runs with `kinetio::block_on` on the calling thread.
//! - `workers = N`: the body runs on one core of an `N`-core runtime
//!   (`Builder::new().workers(N).build()?.try_block_on(..)`), so it can use
//!   `spawn_balanced` and `spawn_on` across the other cores.

#![deny(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use proc_macro::{Delimiter, Group, Ident, Punct, Spacing, Span, TokenStream, TokenTree};

/// Runs an `async fn main` on kinetio.
///
/// ```ignore
/// #[kinetio::main]
/// async fn main() {
///     kinetio::time::sleep(std::time::Duration::from_millis(1)).await;
/// }
/// ```
#[proc_macro_attribute]
pub fn main(args: TokenStream, item: TokenStream) -> TokenStream {
    expand(args, item, false)
}

/// Runs an `async fn` test on kinetio. Adds `#[test]` for you.
///
/// ```ignore
/// #[kinetio::test]
/// async fn it_works() {
///     assert_eq!(kinetio::spawn(async { 2 }).await, 2);
/// }
/// ```
#[proc_macro_attribute]
pub fn test(args: TokenStream, item: TokenStream) -> TokenStream {
    expand(args, item, true)
}

fn expand(args: TokenStream, item: TokenStream, is_test: bool) -> TokenStream {
    let workers = match parse_args(args) {
        Ok(w) => w,
        Err(e) => return e,
    };
    let mut tokens: Vec<TokenTree> = item.into_iter().collect();

    // The body is the last brace group; everything before it is the
    // signature plus any outer attributes and visibility.
    let body = match tokens.pop() {
        Some(TokenTree::Group(g)) if g.delimiter() == Delimiter::Brace => g,
        _ => return error(Span::call_site(), "expected an `async fn` with a body"),
    };

    // Drop the `async` keyword that sits before `fn`.
    let fn_pos = tokens
        .iter()
        .position(|t| matches!(t, TokenTree::Ident(i) if i.to_string() == "fn"));
    let Some(fn_pos) = fn_pos else {
        return error(Span::call_site(), "expected an `async fn`");
    };
    let async_pos = tokens[..fn_pos]
        .iter()
        .rposition(|t| matches!(t, TokenTree::Ident(i) if i.to_string() == "async"));
    let Some(async_pos) = async_pos else {
        return error(tokens[fn_pos].span(), "the function must be `async`");
    };
    tokens.remove(async_pos);

    // Build
    //     let __kinetio_fut = async move <body>;
    //     match <runtime>.and_then(|rt| rt.try_block_on(__kinetio_fut)) {
    //         Ok(v) => v,
    //         Err(e) => <on error>,
    //     }
    // keeping the user's body tokens as they are so errors and panics point
    // at the user's lines.
    //
    // For `main` the generated code never panics: if the runtime cannot be
    // created it prints the error and exits with status 1. For a test, a
    // runtime that cannot start fails the test, which a panic reports.
    let make_rt = match workers {
        None => "::kinetio::Runtime::new()".to_string(),
        Some(n) => format!("::kinetio::Builder::new().workers({n}).build()"),
    };
    let on_err = if is_test {
        "::core::panic!(\"kinetio runtime: {}\", e)"
    } else {
        "{ ::std::eprintln!(\"kinetio runtime: {}\", e); ::std::process::exit(1) }"
    };
    let run = format!(
        "match {make_rt}.and_then(|rt| rt.try_block_on(__kinetio_fut)) {{ \
         ::core::result::Result::Ok(v) => v, \
         ::core::result::Result::Err(e) => {on_err}, }}"
    );
    let (Ok(head), Ok(run)) = (
        "let __kinetio_fut = async move".parse::<TokenStream>(),
        run.parse::<TokenStream>(),
    ) else {
        return error(
            Span::call_site(),
            "kinetio: could not build the runtime call",
        );
    };
    let mut new_body = head;
    new_body.extend([
        TokenTree::Group(body),
        TokenTree::Punct(Punct::new(';', Spacing::Alone)),
    ]);
    new_body.extend(run);

    let mut out = TokenStream::new();
    if is_test {
        match "#[::core::prelude::v1::test]".parse::<TokenStream>() {
            Ok(attr) => out.extend(attr),
            Err(_) => return error(Span::call_site(), "kinetio: could not build #[test]"),
        }
    }
    out.extend(tokens);
    out.extend([TokenTree::Group(Group::new(Delimiter::Brace, new_body))]);
    out
}

/// Accepts nothing, or `workers = <integer>`.
fn parse_args(args: TokenStream) -> Result<Option<usize>, TokenStream> {
    let toks: Vec<TokenTree> = args.into_iter().collect();
    match toks.as_slice() {
        [] => Ok(None),
        [TokenTree::Ident(k), TokenTree::Punct(eq), TokenTree::Literal(v)]
            if k.to_string() == "workers" && eq.as_char() == '=' =>
        {
            let s = v.to_string().replace('_', "");
            let s = s.trim_end_matches("usize");
            match s.parse::<usize>() {
                Ok(n) if n > 0 => Ok(Some(n)),
                _ => Err(error(v.span(), "`workers` must be a positive integer")),
            }
        }
        [t, ..] => Err(error(
            t.span(),
            "unknown argument: expected nothing or `workers = N`",
        )),
    }
}

fn error(span: Span, msg: &str) -> TokenStream {
    let mut ts = TokenStream::new();
    let path = ["core", "compile_error"];
    for seg in path {
        let mut a = Punct::new(':', Spacing::Joint);
        a.set_span(span);
        let mut b = Punct::new(':', Spacing::Alone);
        b.set_span(span);
        ts.extend([TokenTree::Punct(a), TokenTree::Punct(b)]);
        ts.extend([TokenTree::Ident(Ident::new(seg, span))]);
    }
    let mut bang = Punct::new('!', Spacing::Alone);
    bang.set_span(span);
    ts.extend([TokenTree::Punct(bang)]);
    let mut lit = proc_macro::Literal::string(msg);
    lit.set_span(span);
    let mut g = Group::new(
        Delimiter::Parenthesis,
        TokenStream::from(TokenTree::Literal(lit)),
    );
    g.set_span(span);
    ts.extend([TokenTree::Group(g)]);
    let mut semi = Punct::new(';', Spacing::Alone);
    semi.set_span(span);
    ts.extend([TokenTree::Punct(semi)]);
    ts
}
