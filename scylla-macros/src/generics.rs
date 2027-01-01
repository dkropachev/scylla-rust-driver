use proc_macro2::{TokenStream, TokenTree};
use quote::ToTokens;
use syn::{ext::IdentExt, parse_quote};

/// Generates `FieldType: Trait` bounds for the impl derived for a generic struct.
///
/// Field types are bounded instead of type parameters, because a field type
/// may implement the trait under other bounds. For example, a `Wrapper<T>`
/// field may implement it for any `T`.
///
/// Only field types that mention a type or const parameter are bounded. The
/// compiler checks the other ones anyway, and bounds on types that differ only
/// in lifetimes, like `&'a str` and `&'b str`, are ambiguous for it.
///
/// Because of the trait solver, this doesn't work for:
/// - fields like `&'a T` and `&'b T`, which still get ambiguous bounds (E0283),
/// - recursive structs, e.g. `MyStruct<T>` with an `Option<Box<MyStruct<T>>>`
///   field, whose bounds can't be proven (E0275).
#[cpp_contracts_macros::contract(ensures(true))]
pub(crate) fn field_bounds<'a>(
    generics: &'a syn::Generics,
    field_types: impl IntoIterator<Item = &'a syn::Type>,
    trait_: syn::Path,
) -> impl Iterator<Item = syn::WherePredicate> {
    field_types
        .into_iter()
        .filter(|typ| mentions_type_or_const_param(typ, generics))
        .map(move |typ| parse_quote!(#typ: #trait_))
}

#[cpp_contracts_macros::contract(ensures(true))]
fn mentions_type_or_const_param(typ: &syn::Type, generics: &syn::Generics) -> bool {
    #[cpp_contracts_macros::contract(ensures(true))]
    fn is_param(ident: &proc_macro2::Ident, generics: &syn::Generics) -> bool {
        generics.params.iter().any(|param| match param {
            syn::GenericParam::Type(param) => param.ident == *ident,
            syn::GenericParam::Const(param) => param.ident == *ident,
            syn::GenericParam::Lifetime(_) => false,
        })
    }

    #[cpp_contracts_macros::contract(ensures(true))]
    fn mentions(tokens: TokenStream, generics: &syn::Generics) -> bool {
        // Only the two preceding punctuation marks can disqualify an
        // identifier. A qualified path segment and a lifetime are not params.
        let mut previous = (None, None);
        for token in tokens {
            let punctuation = match token {
                TokenTree::Punct(p) => Some(p.as_char()),
                TokenTree::Ident(ident) => {
                    if previous != (Some(':'), Some(':'))
                        && previous.1 != Some('\'')
                        && is_param(&ident, generics)
                    {
                        return true;
                    }
                    None
                }
                TokenTree::Group(group) if mentions(group.stream(), generics) => return true,
                TokenTree::Group(_) | TokenTree::Literal(_) => None,
            };
            previous = (previous.1, punctuation);
        }
        false
    }
    mentions(typ.to_token_stream(), generics)
}

/// Extend a generated lifetime until it is distinct from every input lifetime.
#[cpp_contracts_macros::contract(ensures(true))]
pub(crate) fn fresh_lifetime(
    generics: &syn::Generics,
    mut candidate: syn::Lifetime,
) -> syn::Lifetime {
    while generics
        .lifetimes()
        .any(|lt| lt.lifetime.ident.unraw() == candidate.ident)
    {
        candidate.ident = quote::format_ident!("{}_", candidate.ident.unraw());
    }
    candidate
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lifetimes_avoid_raw_and_ordinary_names() {
        let generics = parse_quote!(<'r#metadata, 'metadata_>);
        let fresh = fresh_lifetime(&generics, parse_quote!('metadata));
        assert_eq!(fresh.ident, "metadata__");
    }

    #[test]
    fn bounds_distinguish_type_parameters_from_path_segments_and_lifetimes() {
        let generics = parse_quote!(<T, const N: usize>);
        for ty in [
            parse_quote!(T::Item),
            parse_quote!(Option<(T,)>),
            parse_quote!([u8; N]),
        ] {
            assert!(mentions_type_or_const_param(&ty, &generics));
        }
        for ty in [
            parse_quote!(module::T),
            parse_quote!(&'T str),
            parse_quote!(Vec<u8>),
        ] {
            assert!(!mentions_type_or_const_param(&ty, &generics));
        }
    }
}
