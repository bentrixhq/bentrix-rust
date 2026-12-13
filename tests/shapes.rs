//! **The shapes a program builds on** (the review's 10.8, S2's Rust items): a [`Client`] is cheap to clone, and a [`Bench`] owns a clone of its door - so it has no lifetime
//! and can be returned from a function, kept in a struct and made from a clone of the client. These are compile-time facts: the file does not build if one stops being true.

use bentrix::{Bench, Client, Error, IntoDoor};

fn is_clone<T: Clone>() {}
fn owns_what_it_needs<T: 'static>() {}

#[test]
fn a_client_is_clone_and_a_bench_has_no_lifetime() {
    is_clone::<Client>();
    owns_what_it_needs::<Bench>();
    owns_what_it_needs::<Client>();

    // A bench made in a function and returned from it: with a borrowed door this does not compile.
    #[allow(dead_code)]
    fn made(client: &Client) -> Result<Bench, Error> {
        Bench::open(client, None, false)
    }
    #[allow(dead_code)]
    fn kept_in_a_struct(client: Client) -> Result<Holder, Error> {
        Ok(Holder { bench: Bench::open(client, None, false)? })
    }
    #[allow(dead_code)]
    struct Holder {
        bench: Bench,
    }
    // Both the client and a reference to it are doors.
    fn is_a_door<D: IntoDoor>() {}
    is_a_door::<Client>();
    is_a_door::<&Client>();
}

/// `Error` can grow without a break: a `match` outside the crate must end in `_` (the variant added in the same change as `Timeout`). A call that runs out of time is that variant.
#[test]
fn an_error_is_matched_with_a_wildcard_and_a_timeout_is_one_of_them() {
    let e = Error::Timeout("t".into());
    let said = match e {
        Error::Timeout(m) => m,
        _ => "another".into(),
    };
    assert_eq!(said, "t");
}
