use std::collections::HashMap;

use darling::{FromAttributes, FromField};
use proc_macro2::Span;
use syn::ext::IdentExt;
use syn::{ImplItem, parse_quote};

use crate::Flavor;

use super::{DeserializeCommonFieldAttrs, DeserializeCommonStructAttrs};

struct StructAttrs {
    crate_path: Option<syn::Path>,

    flavor: Flavor,

    // If true, then the type checking code won't verify the column names.
    // Columns will be matched to struct fields based solely on the order.
    //
    // This annotation only works if `enforce_order` is specified.
    skip_name_checks: bool,
}

impl FromAttributes for StructAttrs {
    #[cpp_contracts_macros::contract(ensures(true))]
    fn from_attributes(attributes: &[syn::Attribute]) -> darling::Result<Self> {
        let mut options = crate::parser::Options::parse(attributes);
        let value = Self {
            crate_path: options.read("crate"),
            flavor: options.read("flavor"),
            skip_name_checks: options.read("skip_name_checks"),
        };
        options.finish(value)
    }
}

impl DeserializeCommonStructAttrs for StructAttrs {
    fn crate_path(&self) -> Option<&syn::Path> {
        self.crate_path.as_ref()
    }
}

struct Field {
    // If true, then the field is not parsed at all, but it is initialized
    // with Default::default() instead. All other attributes are ignored.
    skip: bool,

    // If set, then deserialization will look for the column with given name
    // and deserialize it to this Rust field, instead of just using the Rust
    // field name.
    rename: Option<String>,

    // If true, then - if this column is present but set to null - it will be
    // initialized to Default::default().
    default_when_null: bool,

    ident: syn::Ident,
    ty: syn::Type,
}

impl FromField for Field {
    #[cpp_contracts_macros::contract(ensures(true))]
    fn from_field(field: &syn::Field) -> darling::Result<Self> {
        let ident = crate::parser::require_ident(field.ident.clone())?;
        let mut options = crate::parser::Options::parse(&field.attrs);
        let value = Self {
            skip: options.read("skip"),
            rename: options.read("rename"),
            default_when_null: options.read("default_when_null"),
            ident,
            ty: field.ty.clone(),
        };
        options.finish(value)
    }
}

impl DeserializeCommonFieldAttrs for Field {
    #[cpp_contracts_macros::contract(ensures(result == !self.skip))]
    fn needs_deserialization_impl(&self) -> bool {
        !self.skip
    }

    #[cpp_contracts_macros::contract(ensures(result == (self.skip || self.default_when_null)))]
    fn needs_default(&self) -> bool {
        self.skip || self.default_when_null
    }

    fn deserialize_target(&self) -> &syn::Type {
        &self.ty
    }
}

// derive(DeserializeRow) for the new DeserializeRow trait
#[cpp_contracts_macros::contract(ensures(true))]
pub(crate) fn deserialize_row_derive(
    tokens_input: proc_macro::TokenStream,
) -> Result<syn::ItemImpl, syn::Error> {
    let input = syn::parse(tokens_input)?;

    let implemented_trait: syn::Path = parse_quote! { DeserializeRow };
    let constraining_trait = parse_quote! { DeserializeValue };
    let s = StructDesc::new(&input, "DeserializeRow", constraining_trait)?;

    validate_attrs(&s.attrs, &s.fields)?;

    let items = [
        ImplItem::Fn(s.generate_type_check_method()),
        ImplItem::Fn(s.generate_deserialize_method()),
    ];

    Ok(s.generate_impl(implemented_trait, items))
}

#[cpp_contracts_macros::contract(ensures(true))]
fn validate_attrs(attrs: &StructAttrs, fields: &[Field]) -> Result<(), darling::Error> {
    let mut errors = darling::Error::accumulator();
    let active_fields = fields.iter().filter(|field| !field.skip);

    if attrs.skip_name_checks {
        // Skipping name checks is only available in enforce_order mode
        if attrs.flavor != Flavor::EnforceOrder {
            let error =
                darling::Error::custom("attribute <skip_name_checks> requires <enforce_order>.");
            errors.push(error);
        }

        // <rename> annotations don't make sense with skipped name checks
        for field in active_fields {
            if field.rename.is_some() {
                let err = darling::Error::custom(
                    "<rename> annotations don't make sense with <skip_name_checks> attribute",
                )
                .with_span(&field.ident);
                errors.push(err);
            }
        }
    } else {
        // Detect name collisions caused by `rename`.
        let mut used_names = HashMap::<String, &Field>::new();
        for field in active_fields {
            let column_name = field.column_name();
            if let Some(other_field) = used_names.get(&column_name) {
                let other_field_ident = &other_field.ident;
                let msg = format!(
                    "the column name `{column_name}` used by this struct field is already used by field `{other_field_ident}`"
                );
                let err = darling::Error::custom(msg).with_span(&field.ident);
                errors.push(err);
            } else {
                used_names.insert(column_name, field);
            }
        }
    }

    errors.finish()
}

impl Field {
    // Returns whether this field is mandatory for deserialization.
    #[cpp_contracts_macros::contract(ensures(result == !self.skip))]
    fn is_required(&self) -> bool {
        !self.skip
    }

    // The name of the column corresponding to this Rust struct field
    #[cpp_contracts_macros::contract(ensures(true))]
    fn column_name(&self) -> String {
        match self.rename.as_ref() {
            Some(rename) => rename.to_owned(),
            None => self.ident.unraw().to_string(),
        }
    }

    // A Rust literal representing the name of this field
    #[cpp_contracts_macros::contract(ensures(true))]
    fn cql_name_literal(&self) -> syn::LitStr {
        syn::LitStr::new(&self.column_name(), Span::call_site())
    }
}

type StructDesc = super::StructDescForDeserialize<StructAttrs, Field>;

impl StructDesc {
    #[cpp_contracts_macros::contract(ensures(true))]
    fn generate_type_check_method(&self) -> syn::ImplItemFn {
        match self.attrs.flavor {
            Flavor::MatchByName => TypeCheckUnorderedGenerator(self).generate(),
            Flavor::EnforceOrder => TypeCheckAssumeOrderGenerator(self).generate(),
        }
    }

    #[cpp_contracts_macros::contract(ensures(true))]
    fn generate_deserialize_method(&self) -> syn::ImplItemFn {
        match self.attrs.flavor {
            Flavor::MatchByName => DeserializeUnorderedGenerator(self).generate(),
            Flavor::EnforceOrder => DeserializeAssumeOrderGenerator(self).generate(),
        }
    }
}

struct TypeCheckAssumeOrderGenerator<'sd>(&'sd StructDesc);

impl TypeCheckAssumeOrderGenerator<'_> {
    #[cpp_contracts_macros::contract(ensures(true))]
    fn generate_name_verification(
        &self,
        field_index: usize, //  These two indices can be different because of `skip` attribute
        column_index: usize, // applied to some field.
        field: &Field,
        column_spec: &syn::Ident,
    ) -> Option<syn::Expr> {
        (!self.0.attrs.skip_name_checks).then(|| {
            let macro_internal = self.0.struct_attrs().macro_internal_path();
            let rust_field_name = field.cql_name_literal();

            parse_quote! {
                if #column_spec.name() != #rust_field_name {
                    return ::std::result::Result::Err(
                        #macro_internal::mk_row_typck_err::<Self>(
                            column_types_iter(),
                            #macro_internal::DeserBuiltinRowTypeCheckErrorKind::ColumnNameMismatch {
                                field_index: #field_index,
                                column_index: #column_index,
                                rust_column_name: #rust_field_name,
                                db_column_name: ::std::borrow::ToOwned::to_owned(#column_spec.name()),
                            }
                        )
                    );
                }
            }
        })
    }

    #[cpp_contracts_macros::contract(ensures(true), decreases(iter.len))]
    fn generate(&self) -> syn::ImplItemFn {
        // The generated method will check that the order and the types
        // of the columns correspond fields' names/types.

        let macro_internal = self.0.struct_attrs().macro_internal_path();
        let (frame_lifetime, metadata_lifetime) = self.0.constraint_lifetimes();

        let required_fields_iter = || {
            let fields = self.0.fields();
            (0..fields.len())
                .zip(fields.iter())
                .filter(|(_, f)| f.is_required())
        };
        let required_fields_count = required_fields_iter().count();
        let required_fields_idents: Vec<_> = required_fields_iter()
            .map(|(_, field)| quote::format_ident!("f_{}", field.ident.unraw()))
            .collect();
        let name_verifications = required_fields_iter()
            .zip((0..required_fields_idents.len()).zip(required_fields_idents.iter()))
            .map(|((field_idx, field), (col_idx, fidents))| {
                self.generate_name_verification(field_idx, col_idx, field, fidents)
            });

        let required_fields_deserializers = required_fields_iter().map(|(_, f)| -> syn::Type {
            let typ = f.deserialize_target();
            if f.default_when_null {
                parse_quote! {
                    ::std::option::Option<#typ>
                }
            } else {
                parse_quote! {
                    #typ
                }
            }
        });
        let numbers = 0..required_fields_count;

        parse_quote! {
            #[#macro_internal::contract(ensures(true))]
            fn type_check(
                specs: &[#macro_internal::ColumnSpec],
            ) -> ::std::result::Result<(), #macro_internal::TypeCheckError> {
                let column_types_iter = || ::std::iter::Iterator::map(specs.iter(), |spec| ::std::clone::Clone::clone(spec.typ()).into_owned());

                match specs {
                    [#(#required_fields_idents),*] => {
                        #(
                            // Verify the name (unless `skip_name_checks' is specified)
                            #name_verifications

                            // Verify the type
                            <#required_fields_deserializers as #macro_internal::DeserializeValue<#frame_lifetime, #metadata_lifetime>>::type_check(#required_fields_idents.typ())
                                .map_err(|err| #macro_internal::mk_row_typck_err::<Self>(
                                    column_types_iter(),
                                    #macro_internal::DeserBuiltinRowTypeCheckErrorKind::ColumnTypeCheckFailed {
                                        column_index: #numbers,
                                        column_name: ::std::borrow::ToOwned::to_owned(#required_fields_idents.name()),
                                        err,
                                    }
                                ))?;
                        )*
                        ::std::result::Result::Ok(())
                    },
                    _ => ::std::result::Result::Err(
                        #macro_internal::mk_row_typck_err::<Self>(
                            column_types_iter(),
                            #macro_internal::DeserBuiltinRowTypeCheckErrorKind::WrongColumnCount {
                                rust_cols: #required_fields_count,
                                cql_cols: specs.len(),
                            }
                        ),
                    ),
                }
            }
        }
    }
}

struct DeserializeAssumeOrderGenerator<'sd>(&'sd StructDesc);

impl DeserializeAssumeOrderGenerator<'_> {
    #[cpp_contracts_macros::contract(ensures(true))]
    fn generate_finalize_field(&self, field: &Field) -> syn::Expr {
        if field.skip {
            // Skipped fields are initialized with Default::default()
            return field.default_value();
        }

        let macro_internal = self.0.struct_attrs().macro_internal_path();
        let cql_name_literal = field.cql_name_literal();
        let deserializer = field.deserialize_target();
        let (frame_lifetime, metadata_lifetime) = self.0.constraint_lifetimes();

        let name_check: Option<syn::Stmt> = (!self.0.struct_attrs().skip_name_checks).then(|| parse_quote! {
            if col.spec.name() != #cql_name_literal {
                return ::std::result::Result::Err(#macro_internal::invalid_row_metadata::<Self>(#cql_name_literal, "is out of order"));
            }
        });

        let deserialize_expr: syn::Expr = if field.default_when_null {
            let default_value = field.default_value();
            parse_quote! {
                <::std::option::Option<#deserializer> as #macro_internal::DeserializeValue<#frame_lifetime, #metadata_lifetime>>::deserialize(col.spec.typ(), col.slice)
                    .map_err(|err| #macro_internal::mk_row_deser_err::<Self>(
                        #macro_internal::BuiltinRowDeserializationErrorKind::ColumnDeserializationFailed {
                            column_index: col.index,
                            column_name: <_ as ::std::borrow::ToOwned>::to_owned(col.spec.name()),
                            err,
                        }
                    ))?
                    .unwrap_or_else(|| #default_value)
            }
        } else {
            parse_quote! {
                <#deserializer as #macro_internal::DeserializeValue<#frame_lifetime, #metadata_lifetime>>::deserialize(col.spec.typ(), col.slice)
                    .map_err(|err| #macro_internal::mk_row_deser_err::<Self>(
                        #macro_internal::BuiltinRowDeserializationErrorKind::ColumnDeserializationFailed {
                            column_index: col.index,
                            column_name: <_ as ::std::borrow::ToOwned>::to_owned(col.spec.name()),
                            err,
                        }
                    ))?
            }
        };

        parse_quote!(
            {
                let col = ::std::iter::Iterator::next(&mut row)
                    .ok_or_else(|| #macro_internal::invalid_row_metadata::<Self>(#cql_name_literal, "is missing"))?
                    .map_err(#macro_internal::row_deser_error_replace_rust_name::<Self>)?;

                #name_check

                #deserialize_expr
            }
        )
    }

    #[cpp_contracts_macros::contract(ensures(true))]
    fn generate(&self) -> syn::ImplItemFn {
        let macro_internal = self.0.struct_attrs().macro_internal_path();
        let (frame_lifetime, metadata_lifetime) = self.0.constraint_lifetimes();

        let fields = self.0.fields();
        let field_idents = fields.iter().map(|f| &f.ident);
        let field_finalizers = fields.iter().map(|f| self.generate_finalize_field(f));

        parse_quote! {
            #[#macro_internal::contract(ensures(true))]
            fn deserialize(
                mut row: #macro_internal::ColumnIterator<#frame_lifetime, #metadata_lifetime>,
            ) -> ::std::result::Result<Self, #macro_internal::DeserializationError> {
                ::std::result::Result::Ok(Self {
                    #(#field_idents: #field_finalizers,)*
                })
            }
        }
    }
}

struct TypeCheckUnorderedGenerator<'sd>(&'sd StructDesc);

impl TypeCheckUnorderedGenerator<'_> {
    // An identifier for a bool variable that represents whether given
    // field was already visited during type check
    #[cpp_contracts_macros::contract(ensures(true))]
    fn visited_flag_variable(field: &Field) -> syn::Ident {
        quote::format_ident!("visited_{}", field.ident.unraw())
    }

    // Generates a declaration of a "visited" flag for the purpose of type check.
    // We generate it even if the flag is not required in order to protect
    // from fields appearing more than once
    #[cpp_contracts_macros::contract(ensures(true))]
    fn generate_visited_flag_decl(field: &Field) -> Option<syn::Stmt> {
        (!field.skip).then(|| {
            let visited_flag = Self::visited_flag_variable(field);
            parse_quote! {
                let mut #visited_flag = false;
            }
        })
    }

    // Generates code that, given variable `typ`, type-checks given field
    #[cpp_contracts_macros::contract(ensures(true))]
    fn generate_type_check(&self, field: &Field) -> Option<syn::Block> {
        (!field.skip).then(|| {
            let macro_internal = self.0.struct_attrs().macro_internal_path();
            let (frame_lifetime, metadata_lifetime) = self.0.constraint_lifetimes();
            let visited_flag = Self::visited_flag_variable(field);
            let typ = field.deserialize_target();
            let cql_name_literal = field.cql_name_literal();

            let typ_expr: syn::Type = if field.default_when_null {
                parse_quote! {
                    ::std::option::Option<#typ>
                }
            } else {
                parse_quote! {
                    #typ
                }
            };

            parse_quote! {
                {
                    if !#visited_flag {
                        <#typ_expr as #macro_internal::DeserializeValue<#frame_lifetime, #metadata_lifetime>>::type_check(spec.typ())
                            .map_err(|err| {
                                #macro_internal::mk_row_typck_err::<Self>(
                                    column_types_iter(),
                                    #macro_internal::DeserBuiltinRowTypeCheckErrorKind::ColumnTypeCheckFailed {
                                        column_index,
                                        column_name: <_ as ::std::borrow::ToOwned>::to_owned(#cql_name_literal),
                                        err,
                                    }
                                )
                            })?;
                        #visited_flag = true;
                    } else {
                        return ::std::result::Result::Err(
                            #macro_internal::mk_row_typck_err::<Self>(
                                column_types_iter(),
                                #macro_internal::DeserBuiltinRowTypeCheckErrorKind::DuplicatedColumn {
                                    column_index,
                                    column_name: #cql_name_literal,
                                }
                            )
                        )
                    }
                }
            }
        })
    }

    // Generates code that appends the flag name if it is missing.
    // The generated code is used to construct a nice error message.
    #[cpp_contracts_macros::contract(ensures(true))]
    fn generate_append_name(field: &Field) -> Option<syn::Block> {
        field.is_required().then(|| {
            let visited_flag = Self::visited_flag_variable(field);
            let cql_name_literal = field.cql_name_literal();
            parse_quote! {
                {
                    if !#visited_flag {
                        missing_fields.push(#cql_name_literal);
                    }
                }
            }
        })
    }

    #[cpp_contracts_macros::contract(ensures(true), decreases(iter.len))]
    fn generate(&self) -> syn::ImplItemFn {
        let macro_internal = self.0.struct_attrs().macro_internal_path();

        let fields = self.0.fields();
        let visited_field_declarations = fields.iter().flat_map(Self::generate_visited_flag_decl);
        let type_check_blocks = fields.iter().flat_map(|f| self.generate_type_check(f));
        let append_name_blocks = fields.iter().flat_map(Self::generate_append_name);
        let nonskipped_field_names = fields
            .iter()
            .filter(|f| !f.skip)
            .map(|f| f.cql_name_literal());
        let required_flags = fields
            .iter()
            .filter(|f| f.is_required())
            .map(Self::visited_flag_variable);

        parse_quote! {
            #[#macro_internal::contract(ensures(true))]
            fn type_check(
                specs: &[#macro_internal::ColumnSpec],
            ) -> ::std::result::Result<(), #macro_internal::TypeCheckError> {
                // For each required field, generate a "visited" boolean flag
                #(#visited_field_declarations)*

                let column_types_iter = || ::std::iter::Iterator::map(specs.iter(), |spec| ::std::clone::Clone::clone(spec.typ()).into_owned());

                for (column_index, spec) in ::std::iter::Iterator::zip(0..specs.len(), specs.iter()) {
                    // Pattern match on the name and verify that the type is correct.
                    match spec.name() {
                        #(#nonskipped_field_names => #type_check_blocks,)*
                        _unknown => {
                            return ::std::result::Result::Err(
                                #macro_internal::mk_row_typck_err::<Self>(
                                    column_types_iter(),
                                    #macro_internal::DeserBuiltinRowTypeCheckErrorKind::ColumnWithUnknownName {
                                        column_index,
                                        column_name: <_ as ::std::borrow::ToOwned>::to_owned(spec.name())
                                    }
                                )
                            )
                        }
                    }
                }

                if !(true #(&& #required_flags)*) {
                    // If there are some missing required fields, generate an error
                    // which contains missing field names
                    let mut missing_fields = ::std::vec::Vec::<&'static str>::new();
                    #(#append_name_blocks)*
                    return ::std::result::Result::Err(
                        #macro_internal::mk_row_typck_err::<Self>(
                            column_types_iter(),
                            #macro_internal::DeserBuiltinRowTypeCheckErrorKind::ValuesMissingForColumns {
                                column_names: missing_fields
                            }
                        )
                    )
                }

                ::std::result::Result::Ok(())
            }
        }
    }
}

struct DeserializeUnorderedGenerator<'sd>(&'sd StructDesc);

impl DeserializeUnorderedGenerator<'_> {
    // An identifier for a variable that is meant to store the parsed variable
    // before being ultimately moved to the struct on deserialize
    #[cpp_contracts_macros::contract(ensures(true))]
    fn deserialize_field_variable(field: &Field) -> syn::Ident {
        quote::format_ident!("f_{}", field.ident.unraw())
    }

    // Generates an expression which produces a value ready to be put into a field
    // of the target structure
    #[cpp_contracts_macros::contract(ensures(true))]
    fn generate_finalize_field(&self, field: &Field) -> syn::Expr {
        if field.skip {
            // Skipped fields are initialized with Default::default()
            return field.default_value();
        }

        let macro_internal = self.0.struct_attrs().macro_internal_path();
        let deserialize_field = Self::deserialize_field_variable(field);
        let cql_name_literal = field.cql_name_literal();
        parse_quote! {
            #deserialize_field.ok_or_else(|| #macro_internal::invalid_row_metadata::<Self>(#cql_name_literal, "is missing"))?
        }
    }

    // Generated code that performs deserialization when the raw field
    // is being processed
    #[cpp_contracts_macros::contract(ensures(true))]
    fn generate_deserialization(&self, field: &Field) -> syn::Expr {
        let cql_name_literal = field.cql_name_literal();
        let macro_internal = self.0.struct_attrs().macro_internal_path();
        let (frame_lifetime, metadata_lifetime) = self.0.constraint_lifetimes();
        let deserialize_field = Self::deserialize_field_variable(field);
        let deserializer = field.deserialize_target();

        let deserialize_expr: syn::Expr = if field.default_when_null {
            let default_value = field.default_value();
            parse_quote! {
                <::std::option::Option<#deserializer> as #macro_internal::DeserializeValue<#frame_lifetime, #metadata_lifetime>>::deserialize(col.spec.typ(), col.slice)
                    .map_err(|err| {
                        #macro_internal::mk_row_deser_err::<Self>(
                            #macro_internal::BuiltinRowDeserializationErrorKind::ColumnDeserializationFailed {
                                column_index: col.index,
                                column_name: <_ as ::std::borrow::ToOwned>::to_owned(col.spec.name()),
                                err,
                            }
                        )
                    })?
                    .unwrap_or_else(|| #default_value)
            }
        } else {
            parse_quote! {
                <#deserializer as #macro_internal::DeserializeValue<#frame_lifetime, #metadata_lifetime>>::deserialize(col.spec.typ(), col.slice)
                    .map_err(|err| {
                        #macro_internal::mk_row_deser_err::<Self>(
                            #macro_internal::BuiltinRowDeserializationErrorKind::ColumnDeserializationFailed {
                                column_index: col.index,
                                column_name: <_ as ::std::borrow::ToOwned>::to_owned(col.spec.name()),
                                err,
                            }
                        )
                    })?
            }
        };

        parse_quote! {
            {
                if #deserialize_field.is_some() {
                    return ::std::result::Result::Err(#macro_internal::invalid_row_metadata::<Self>(#cql_name_literal, "is duplicated"));
                }

                #deserialize_field = ::std::option::Option::Some(
                    #deserialize_expr
                );
            }
        }
    }

    // Generate a declaration of a variable that temporarily keeps
    // the deserialized value
    #[cpp_contracts_macros::contract(ensures(true))]
    fn generate_deserialize_field_decl(field: &Field) -> Option<syn::Stmt> {
        (!field.skip).then(|| {
            let deserialize_field = Self::deserialize_field_variable(field);
            parse_quote! {
                let mut #deserialize_field = ::std::option::Option::None;
            }
        })
    }

    #[cpp_contracts_macros::contract(ensures(true))]
    fn generate(&self) -> syn::ImplItemFn {
        let macro_internal = self.0.struct_attrs().macro_internal_path();
        let (frame_lifetime, metadata_lifetime) = self.0.constraint_lifetimes();
        let fields = self.0.fields();

        let deserialize_field_decls = fields
            .iter()
            .flat_map(Self::generate_deserialize_field_decl);
        let deserialize_blocks = fields
            .iter()
            .filter(|f| !f.skip)
            .map(|f| self.generate_deserialization(f));
        let field_idents = fields.iter().map(|f| &f.ident);
        let nonskipped_field_names = fields
            .iter()
            .filter(|&f| !f.skip)
            .map(|f| f.cql_name_literal());

        let field_finalizers = fields.iter().map(|f| self.generate_finalize_field(f));

        // TODO: Allow collecting unrecognized fields into some special field

        parse_quote! {
            #[#macro_internal::contract(ensures(true))]
            fn deserialize(
                row: #macro_internal::ColumnIterator<#frame_lifetime, #metadata_lifetime>,
            ) -> ::std::result::Result<Self, #macro_internal::DeserializationError> {

                // Generate fields that will serve as temporary storage
                // for the fields' values. Those are of type Option<FieldType>.
                #(#deserialize_field_decls)*

                for col in row {
                    let col = col.map_err(#macro_internal::row_deser_error_replace_rust_name::<Self>)?;
                    // Pattern match on the field name and deserialize.
                    match col.spec.name() {
                        #(#nonskipped_field_names => #deserialize_blocks,)*
                        unknown => return ::std::result::Result::Err(#macro_internal::invalid_row_metadata::<Self>(unknown, "is unexpected")),
                    }
                }

                // Create the final struct. The finalizer expressions convert
                // the temporary storage fields to the final field values.
                // For example, if a field is missing but marked as
                // `default_when_null` it will create a default value, otherwise
                // it will report an error.
                ::std::result::Result::Ok(Self {
                    #(#field_idents: #field_finalizers,)*
                })
            }
        }
    }
}
