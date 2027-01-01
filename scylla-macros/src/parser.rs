use syn::{Data, DeriveInput, Fields, FieldsNamed};

/// Parses a struct DeriveInput and returns named fields of this struct.
#[cpp_contracts_macros::contract(ensures(true))]
pub(crate) fn parse_named_fields<'a>(
    input: &'a DeriveInput,
    current_derive: &str,
) -> Result<&'a FieldsNamed, syn::Error> {
    let create_err_msg =
        || format!("derive({current_derive}) works only for structs with named fields");

    match &input.data {
        Data::Struct(data) => match &data.fields {
            Fields::Named(named_fields) => Ok(named_fields),
            _ => Err(syn::Error::new_spanned(data.struct_token, create_err_msg())),
        },
        Data::Enum(e) => Err(syn::Error::new_spanned(e.enum_token, create_err_msg())),
        Data::Union(u) => Err(syn::Error::new_spanned(u.union_token, create_err_msg())),
    }
}

/// Store only named fields after parsing, even when a caller builds a syn
/// field by hand without an identifier.
#[cpp_contracts_macros::contract(ensures(true))]
pub(crate) fn require_ident(ident: Option<syn::Ident>) -> darling::Result<syn::Ident> {
    ident.ok_or_else(|| darling::Error::custom("expected a named field"))
}

/// Read each option once, keeping the original syntax nodes for diagnostics.
/// Darling still parses every value. An absent option uses its type's default.
pub(crate) struct Options {
    items: Vec<(String, darling::ast::NestedMeta)>,
    keys: Vec<&'static str>,
    errors: darling::error::Accumulator,
}

impl Options {
    #[cpp_contracts_macros::contract(ensures(true))]
    pub(crate) fn parse(attrs: &[syn::Attribute]) -> Self {
        use darling::{Error, ast::NestedMeta};
        let mut errors = Error::accumulator();
        let mut items = Vec::new();
        for attr in attrs.iter().filter(|attr| attr.path().is_ident("scylla")) {
            let Some(list) = errors.handle(darling::util::parse_attribute_to_meta_list(attr))
            else {
                continue;
            };
            let Some(entries) =
                errors.handle(NestedMeta::parse_meta_list(list.tokens).map_err(Into::into))
            else {
                continue;
            };
            for entry in entries {
                let path = match &entry {
                    NestedMeta::Meta(meta) => meta.path(),
                    NestedMeta::NameValueInvalidExpr(meta) => &meta.path,
                    NestedMeta::Lit(lit) => {
                        errors.push(Error::unsupported_format("literal").with_span(lit));
                        continue;
                    }
                };
                items.push((darling::util::path_to_string(path), entry));
            }
        }
        Self {
            items,
            keys: Vec::new(),
            errors,
        }
    }

    #[cpp_contracts_macros::contract(ensures(true))]
    pub(crate) fn read<T: darling::FromMeta + Default>(&mut self, key: &'static str) -> T {
        self.keys.push(key);
        let mut matches = self.items.iter().filter(|(name, _)| name == key);
        let Some((_, first)) = matches.next() else {
            return T::default();
        };
        for (_, duplicate) in matches {
            self.errors
                .push(darling::Error::duplicate_field(key).with_span(duplicate));
        }
        self.errors
            .handle(T::from_nested_meta(first).map_err(|err| err.at(key)))
            .unwrap_or_default()
    }

    #[cpp_contracts_macros::contract(ensures(true))]
    pub(crate) fn finish<T>(mut self, value: T) -> darling::Result<T> {
        for (name, item) in self.items {
            if !self.keys.contains(&name.as_str()) {
                self.errors.push(
                    darling::Error::unknown_field_with_alts(&name, &self.keys).with_span(&item),
                );
            }
        }
        self.errors.finish()?;
        Ok(value)
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn collects_duplicates_unknown_keys_and_invalid_values() {
        let attrs = [
            syn::parse_quote!(#[scylla(skip = 17, unexpected)]),
            syn::parse_quote!(#[scylla(skip, "bad")]),
        ];
        let mut options = super::Options::parse(&attrs);
        let skip: bool = options.read("skip");
        assert_eq!(options.finish(skip).unwrap_err().len(), 4);
    }

    #[test]
    fn missing_ident_is_a_diagnostic() {
        assert!(super::require_ident(None).is_err());
    }
}
