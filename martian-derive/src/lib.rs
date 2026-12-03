#![recursion_limit = "256"]

/// TODO:
/// - Handle default values for FileType
/// - Repo wide reorganization
use martian::{utils, MartianBlanketType, MartianPrimaryType, StageKind, Volatile, MARTIAN_TOKENS};
use quote::quote;
use std::collections::{HashMap, HashSet};
use std::str::FromStr;
use syn::{
    Data, DeriveInput, Error, Expr, Fields, Ident, ImplItem, ItemImpl, ItemStruct, Lit, Meta, Type,
};

const ATTR_NOT_ON_TRAIT_IMPL_ERROR: &str = r#"The attribute #[make_mro] should only be applied to `martian::MartianMain` or `martian::MartianStage` trait implementation of a stage struct"#;
const MARTIAN_MAIN_TRAIT: &str = "MartianMain";
const MARTIAN_STAGE_TRAIT: &str = "MartianStage";
const STAGE_INPUT_IDENT: &str = "StageInputs";
const STAGE_OUTPUT_IDENT: &str = "StageOutputs";
const CHUNK_INPUT_IDENT: &str = "ChunkInputs";
const CHUNK_OUTPUT_IDENT: &str = "ChunkOutputs";

const MARTIAN_STRUCT_NOT_ON_NAMED_STRUCT_ERROR: &str =
    r#"#[derive(MartianStruct)] can only be used on structs with named fields."#;
const INVALID_MRO_TYPE_ERROR: &str = r#""The usage of mro_type should be of form #[mro_type="type"] or #[mro_type="type[]"], where type can be one of: int, float, string, bool, map, path""#;

/// When this attribute is applied to the `MartianMain` or `MartianStage` trait implementation of
/// a stage struct, it derives the trait `MroMaker` to the stage struct, which lets you generate
/// the mro corresponding to the stage.
///
/// You can optionally specify `mem_gb`, `threads`, `vmem_gb` and `volatile` within this proc-macro.
/// For example, use `#[make_mro(mem_gb = 4, threads = 2]` for setting `mem_gb` and `threads` that would
/// appear in the `using()` section of the mro definition.
///
/// The stage name in the mro must be specified explicitly using `stage_name`, in SHOUTY_SNAKE_CASE
/// and without quotes, for example: `#[make_mro(stage_name = MY_STAGE_NAME, mem_gb = 2)]`.
/// It is not derived from the name of the stage struct.
///
/// For examples on how to use it and customize, take a look at `tests/test_full_mro.rs`
#[proc_macro_attribute]
pub fn make_mro(
    attr: proc_macro::TokenStream,
    item: proc_macro::TokenStream,
) -> proc_macro::TokenStream {
    // ::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::
    // STEP 0
    // ::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::
    // Parse the attributes and emit error if it is invalid
    // Attributes are stuff inside the bracket after make_mro in
    // `#[make_mro(mem_gb = 4, threads = 2)]`
    // If we get valid attributes, create `fn using_attributes() -> MroUsing;`
    let parsed_attr: MakeMroAttr = match attr.to_string().parse() {
        Ok(parsed) => parsed,
        Err(e) => {
            let attr2 = proc_macro2::TokenStream::from(attr);
            return syn::Error::new_spanned(attr2, e).to_compile_error().into();
        }
    };

    // If a stage name is specified, make sure it's in SHOUTY_SNAKE_CASE
    if let Some(ref name) = parsed_attr.stage_name {
        let expected = utils::to_shouty_snake_case(name);
        if expected != *name {
            let span = attr
                .into_iter()
                .find(|tt| {
                    if let proc_macro::TokenTree::Ident(ref ident) = tt {
                        ident.to_string() == "stage_name"
                    } else {
                        false
                    }
                })
                .unwrap()
                .span()
                .into();
            return syn::Error::new(
                span,
                format!(
                    "`stage_name` needs to be in SHOUTY_SNAKE_CASE (without any surrounding quotes). \
                    Found {name}, use {expected} instead",
                ),
            )
            .to_compile_error()
            .into();
        }
    }

    let mem_gb_quote = parsed_attr
        .mem_gb
        .map(|x| quote![mem_gb: Some(#x),])
        .unwrap_or_default();
    let vmem_gb_quote = parsed_attr
        .vmem_gb
        .map(|x| quote![vmem_gb: Some(#x),])
        .unwrap_or_default();
    let threads_quote = parsed_attr
        .threads
        .map(|x| quote![threads: Some(#x),])
        .unwrap_or_default();
    let volatile_quote = match parsed_attr.volatile {
        Some(k) => match k {
            Volatile::Strict => quote![volatile: Some(::martian::Volatile::Strict),],
            Volatile::False => quote![volatile: Some(::martian::Volatile::False),],
        },
        None => quote![volatile: None,],
    };
    let using_attributes_fn = quote![
        fn using_attributes() -> ::martian::MroUsing {
            #[allow(clippy::needless_update)]
            ::martian::MroUsing {
                #mem_gb_quote
                #threads_quote
                #vmem_gb_quote
                #volatile_quote
                ..Default::default()
            }
        }
    ];

    // ::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::
    // STEP 1
    // ::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::
    // Make sure that #[make_mro] attribute is used on a trait impl and not
    // anything else.
    // The way we achieve it is to try parsing the input TokenStrean as `ItemImpl`
    // and checking the parse result
    let item_impl = match syn::parse::<ItemImpl>(item.clone()) {
        Ok(item_impl) => item_impl,
        Err(_) => {
            let span = proc_macro2::TokenStream::from(item);
            return syn::Error::new_spanned(span, ATTR_NOT_ON_TRAIT_IMPL_ERROR)
                .to_compile_error()
                .into();
        }
    };

    // ::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::
    // STEP 2
    // ::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::
    // Identify whether #[make_mro] was applied to a `MartianMain` or `MartianStage`
    // If we find that it was applied to a different trait impl, produce a
    // sensible compile error. This only checks for the trait by name, so it is possible
    // to trick the compiler to continue, but it should fail later if the trait
    // signature is different from the one defined in `martian` crate
    let trait_path = item_impl.trait_.unwrap().1;
    let which_trait = match parse_which_trait(trait_path) {
        Ok(t) => t,
        Err(e) => return e.to_compile_error().into(),
    };

    // ::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::
    // STEP 3
    // ::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::
    // Now we know which trait the attribute has been applied to. Find out the
    // name of the stage struct. We need to implement `MakeMro` trait for this
    // struct.
    // TODO: This might also be a good time to check that the implementation is
    // actually for a unit struct. But is it possible?
    let stage_struct = item_impl.self_ty;
    let stage_struct_name = match *stage_struct {
        Type::Path(ref ty_path) => {
            let segments = &ty_path.path.segments;
            segments.iter().last().unwrap().ident.to_string()
        }
        _ => {
            let span = proc_macro2::TokenStream::from(item);
            return syn::Error::new_spanned(span, "Expecting the impl for a struct.")
                .to_compile_error()
                .into();
        }
    };
    // Stage name is the name of the stage in the mro. It must be set explicitly
    // using the `stage_name` attribute. It is not derived from the struct name,
    // so that renaming the struct cannot silently rename the stage.
    let Some(stage_name) = parsed_attr.stage_name else {
        return syn::Error::new(
            proc_macro2::Span::call_site(),
            format!(
                "#[make_mro] requires an explicit stage name. \
                Add `stage_name = {}` to the attribute, for example \
                `#[make_mro(stage_name = {})]`, using the name of the stage in the mro.",
                utils::to_shouty_snake_case(&stage_struct_name),
                utils::to_shouty_snake_case(&stage_struct_name),
            ),
        )
        .to_compile_error()
        .into();
    };
    let stage_name_fn = quote![
        fn stage_name() -> &'static str {
            #stage_name
        }
    ];

    // ::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::
    // STEP 4
    // ::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::
    // Find out the associated types `StageInputs`, `StageOutputs`,
    // `ChunkInputs`, `ChunkOutputs` and meke the two finctions
    // - `fn stage_in_and_out() -> InAndOut;`
    // - `fn chunk_in_and_out() -> Option<InAndOut>;`
    let mut builder = AssociatedTypeBuilder::default();
    for impl_item in &item_impl.items {
        if let ImplItem::Type(ty) = impl_item {
            builder.add(ty.ident.clone(), ty.ty.clone());
        }
    }
    let stage_var_fn = builder.to_quote(which_trait);

    // ::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::
    // STEP 5
    // ::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::
    // Stitch the quotes together
    let (impl_generics, _, where_clause) = item_impl.generics.split_for_impl();
    let item_clone2 = proc_macro2::TokenStream::from(item);
    quote![
        #item_clone2
        #[automatically_derived]
        impl #impl_generics ::martian::MroMaker for #stage_struct #where_clause {
            #stage_var_fn
            #stage_name_fn
            #using_attributes_fn
        }
    ]
    .into()
}

#[derive(Default)]
struct AssociatedTypeBuilder {
    stage_inputs: Option<Type>,
    stage_outputs: Option<Type>,
    chunk_inputs: Option<Type>,
    chunk_outputs: Option<Type>,
}

impl AssociatedTypeBuilder {
    fn add(&mut self, associated_type_key: Ident, associated_type_val: Type) {
        match associated_type_key.to_string().as_ref() {
            STAGE_INPUT_IDENT => {
                if self.stage_inputs.is_some() {
                    unreachable!("Found multiple assignments for associated type {}. I am not sure how to proceed.", STAGE_INPUT_IDENT)
                }
                self.stage_inputs = Some(associated_type_val);
            }
            STAGE_OUTPUT_IDENT => {
                if self.stage_outputs.is_some() {
                    unreachable!("Found multiple assignments for associated type {}. I am not sure how to proceed.", STAGE_OUTPUT_IDENT)
                }
                self.stage_outputs = Some(associated_type_val);
            }
            CHUNK_INPUT_IDENT => {
                if self.chunk_inputs.is_some() {
                    unreachable!(
                        "Found multiple assignments for associated type {}. \
                    I am not sure how to proceed.",
                        CHUNK_INPUT_IDENT
                    )
                }
                self.chunk_inputs = Some(associated_type_val);
            }
            CHUNK_OUTPUT_IDENT => {
                if self.chunk_outputs.is_some() {
                    unreachable!(
                        "Found multiple assignments for associated type {}. \
                    I am not sure how to proceed.",
                        CHUNK_INPUT_IDENT
                    )
                }
                self.chunk_outputs = Some(associated_type_val);
            }
            s => unreachable!(
                "Got an unexpected associated type {}. \
                I am not sure how to proceed",
                s
            ),
        }
    }
    fn to_quote(&self, which: StageKind) -> proc_macro2::TokenStream {
        assert!(self.stage_inputs.is_some());
        assert!(self.stage_outputs.is_some());
        let si = self.stage_inputs.clone().unwrap();
        let so = self.stage_outputs.clone().unwrap();
        let stage_in_out_fn = quote![
            fn stage_in_and_out() -> ::martian::InAndOut {
                ::martian::InAndOut {
                    inputs: <#si as ::martian::MartianStruct>::mro_fields(),
                    outputs: <#so as ::martian::MartianStruct>::mro_fields(),
                }
            }
        ];
        let chunk_in_out_fn = match which {
            StageKind::MainOnly => {
                assert!(self.chunk_inputs.is_none());
                assert!(self.chunk_outputs.is_none());
                quote![
                    fn chunk_in_and_out() -> Option<::martian::InAndOut> {
                        None
                    }
                ]
            }
            StageKind::WithSplit => {
                assert!(self.chunk_inputs.is_some());
                assert!(self.chunk_outputs.is_some());
                let ci = self.chunk_inputs.clone().unwrap();
                let co = self.chunk_outputs.clone().unwrap();
                quote![
                    fn chunk_in_and_out() -> Option<::martian::InAndOut> {
                        Some(::martian::InAndOut {
                            inputs: <#ci as ::martian::MartianStruct>::mro_fields(),
                            outputs: <#co as ::martian::MartianStruct>::mro_fields(),
                        })
                    }
                ]
            }
        };
        quote![
            #stage_in_out_fn
            #chunk_in_out_fn
        ]
    }
}

// Identify which trait impl the attribute is applied to among `MartianMain`
// and `MartianStage`. If we find that this is applied to a different trait,
// return an error.
fn parse_which_trait(trait_path: syn::Path) -> Result<StageKind, Error> {
    let mut last_ident = String::from("");
    let span = trait_path.segments[0].ident.span();
    for segment in trait_path.segments {
        if segment.ident == MARTIAN_MAIN_TRAIT {
            return Ok(StageKind::MainOnly);
        }
        if segment.ident == MARTIAN_STAGE_TRAIT {
            return Ok(StageKind::WithSplit);
        }
        last_ident = segment.ident.to_string();
    }

    Err(Error::new(
        span,
        format!(
            "{}. You are trying to use it on {} trait implementation.",
            ATTR_NOT_ON_TRAIT_IMPL_ERROR, last_ident
        ),
    ))
}

// A macro to create MakeMroAttr struct which will parse a comma separated
// `key=value` pairs. The input to the macro is the list of keys and their
// type. All they keys are optional and the type can be any type which can be
// parsed
macro_rules! attr_parse {
    ($($property:ident: $type:ty),*) => {
        #[derive(Debug, Default, PartialEq)]
        struct MakeMroAttr {
            $($property: Option<$type>,)*
        }
        impl FromStr for MakeMroAttr {
            type Err = String;
            fn from_str(s: &str) -> Result<Self, Self::Err> {
                // When we specify negative values, for e.g #[make_mro(threads = -4)]
                // casting the attribute Tokenstream to String intoduces an additional
                // space after `-`, i.e we get "threads=- 4". So we get rid of the
                // whitespaces here
                let s: String = s.split_whitespace().collect();
                if s.is_empty() {
                    return Ok(MakeMroAttr::default());
                }
                $(let mut $property = None;)*
                for using_spec in s.split(',') {
                    let parts: Vec<_> = using_spec.trim().splitn(3, '=').map(str::trim).collect();
                    if parts.len() != 2 {
                        return Err(format!(
                            "Expecting a comma separated `key=value` like tokens here. \
                            The allowed keys are: [{}]",
                            stringify!($($property),*)));
                    }
                    match parts[0] {
                        $(stringify!($property) => {
                            // Make sure that this is the first assignment
                            if $property.is_some() {
                                return Err(format!("Found multiple assignments for {}.", parts[0]))
                            }
                            $property = match parts[1].parse::<$type>() {
                                Ok(parsed) => Some(parsed),
                                Err(_) => return Err(format!(
                                    "Unable to parse {0} as {1} from `{0}={2}`",
                                    parts[0], stringify!($type), parts[1]))
                            };
                        },)*
                        _ => return Err(format!(
                            "Expecting a comma separated `key=value` like tokens here. \
                            The allowed keys are: [{}]. Found an invalid key {}",
                            stringify!($($property),*), parts[0]))
                    }
                }
                Ok(MakeMroAttr {
                    $($property,)*
                })
            }
        }
    }
}

attr_parse!(
    mem_gb: i16,
    threads: i16,
    vmem_gb: i16,
    special: String,
    volatile: Volatile,
    stage_name: String
);

/// Structs which are used as associated types in `MartianMain` or `MartianStage`
/// traits need to implement `MartianStruct`. You can derive it using `#[derive(MartianStruct)]`
/// Each field in the struct needs to implement `AsMartianBlanketType`. This is implemented
/// for most basic Rust types. You can derive it on custom structs or enum using `#[derive(MartianType)]`.
///
/// You can optionally annotate the mro type manually for each field (`#[mro_type = "map[]"]` for example).
/// This is useful if the datatype for the field is from a third party crate.
///
/// You can optionally add a field to the "retain" section of the mro using `#[mro_retain]`.
///
#[proc_macro_derive(MartianStruct, attributes(mro_retain, mro_type, mro_filename))]
pub fn martian_struct(item: proc_macro::TokenStream) -> proc_macro::TokenStream {
    // ::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::
    // STEP 1
    // ::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::
    // Make sure that #[derive(MartianStruct)] is used on struct
    // The way we achieve it is to try parsing the input TokenStrean as `ItemStruct`
    // and checking the parse result
    let item_struct = match syn::parse::<ItemStruct>(item.clone()) {
        Ok(item_struct) => item_struct,
        Err(_) => {
            let span = proc_macro2::TokenStream::from(item);
            return syn::Error::new_spanned(span, MARTIAN_STRUCT_NOT_ON_NAMED_STRUCT_ERROR)
                .to_compile_error()
                .into();
        }
    };

    // ::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::
    // STEP 2
    // ::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::
    // Collect the fields of the struct. If we get a unit struct or tuple struct
    // produce a compile error.
    let fields = match item_struct.fields.clone() {
        Fields::Named(f) => f.named,
        _ => {
            let span = proc_macro2::TokenStream::from(item);
            return syn::Error::new_spanned(span, MARTIAN_STRUCT_NOT_ON_NAMED_STRUCT_ERROR)
                .to_compile_error()
                .into();
        }
    };

    // ::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::
    // STEP 3
    // ::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::
    // Generate tokenstream for `MroField` calls for each field
    // Make sure that none of the field names are martian keywords.
    // Parse the #[mro_retain] attributes attached to the field, and make sure
    // that no serde field attributes are used
    let mut vec_inner = Vec::with_capacity(fields.len());
    let blacklist: HashSet<&str> = MARTIAN_TOKENS.iter().copied().collect();
    for field in fields {
        let name = field.ident.clone().unwrap().to_string();
        let mut retain = false;
        let mut mro_type = None;
        let mut doc_comment = None;
        let mut mro_filename = None;

        for attr in &field.attrs {
            if attr.path().is_ident("mro_retain") {
                if !matches!(attr.meta, syn::Meta::Path(_)) {
                    return syn::Error::new_spanned(field, "mro_retain accepts no arguments")
                        .to_compile_error()
                        .into();
                }
                retain = true;
            }

            if attr.path().is_ident("serde") {
                return syn::Error::new_spanned(
                    field,
                    "Cannot use serde attributes here. \
                     This might be okay, but it's hard to guarantee that deriving \
                     MartianStruct would work correctly when using serde attributes.",
                )
                .to_compile_error()
                .into();
            }

            if attr.path().is_ident("mro_type") {
                let syn::Meta::NameValue(syn::MetaNameValue {
                    path: _,
                    eq_token: _,
                    value:
                        syn::Expr::Lit(syn::ExprLit {
                            attrs,
                            lit: syn::Lit::Str(val),
                        }),
                }) = &attr.meta
                else {
                    return syn::Error::new_spanned(field, INVALID_MRO_TYPE_ERROR)
                        .to_compile_error()
                        .into();
                };

                if !attrs.is_empty() {
                    return syn::Error::new_spanned(field, INVALID_MRO_TYPE_ERROR)
                        .to_compile_error()
                        .into();
                }

                if val.value().parse::<MartianBlanketType>().is_err() {
                    let value = val.value();
                    return syn::Error::new_spanned(
                        field,
                        format!("{INVALID_MRO_TYPE_ERROR}. Found {value}"),
                    )
                    .to_compile_error()
                    .into();
                }

                if mro_type.is_some() {
                    return syn::Error::new_spanned(
                        field,
                        format!("Specified #[mro_type] twice for field '{name}'"),
                    )
                    .to_compile_error()
                    .into();
                }

                mro_type = Some(val.value())
            } else if attr.path().is_ident("doc") && doc_comment.is_none() {
                if let Meta::NameValue(meta) = &attr.meta {
                    if let Expr::Lit(elit) = &meta.value {
                        if let Lit::Str(lstr) = &elit.lit {
                            let val = lstr.value();
                            let trimmed = val.trim();
                            if !trimmed.is_empty() {
                                doc_comment = Some(trimmed.to_string());
                            }
                        }
                    }
                }
            } else if attr.path().is_ident("mro_filename") {
                if let Meta::NameValue(meta) = &attr.meta {
                    if let Expr::Lit(elit) = &meta.value {
                        if let Lit::Str(lstr) = &elit.lit {
                            mro_filename = Some(lstr.value());
                        }
                    }
                }
            }
        }
        if name.starts_with("__") {
            return syn::Error::new(
                field.ident.unwrap().span(),
                "Identifiers are not allowed to start with __",
            )
            .to_compile_error()
            .into();
        }
        if blacklist.contains(name.as_str()) {
            return syn::Error::new(
                field.ident.unwrap().span(),
                format!(
                    "Field name {} is not allowed here since it is a martian keyword",
                    name
                ),
            )
            .to_compile_error()
            .into();
        }
        let ty = field.clone().ty;

        let actual_type = match mro_type {
            Some(t) => quote![#t.parse().unwrap()],
            None => quote![<#ty as ::martian::AsMartianBlanketType>::as_martian_blanket_type()],
        };

        if mro_filename.is_some() && doc_comment.is_none() {
            doc_comment = Some("".to_string());
        }

        let doc_comment_code = match doc_comment {
            Some(t) => {
                quote![Some(#t.to_string())]
            }
            None => quote![None],
        };

        let mro_filename_code = match mro_filename {
            Some(t) => quote![Some(#t.to_string())],
            None => quote![None],
        };

        vec_inner.push(if retain {
            quote![
                <::martian::MroField>::retained(#name, #actual_type, #doc_comment_code, #mro_filename_code)
            ]
        } else {
            quote![
                <::martian::MroField>::new(#name, #actual_type, #doc_comment_code, #mro_filename_code)
            ]
        });
    }

    // ::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::
    // STEP 4
    // ::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::
    // Generate the `impl MartianStruct` token stream
    // Handle generics in the struct
    let (impl_generics, ty_generics, where_clause) = item_struct.generics.split_for_impl();
    let item_ident = item_struct.ident.clone();
    let item_ident_str = item_ident.to_string();
    let final_token = quote![
        #[automatically_derived]
        impl #impl_generics ::martian::MartianStruct for #item_ident #ty_generics #where_clause {
            fn mro_fields() -> Vec<::martian::MroField> {
                vec![
                    #(#vec_inner),*
                ]
            }
        }

        #[automatically_derived]
        impl #impl_generics ::martian::AsMartianPrimaryType for #item_ident #ty_generics #where_clause {
            fn as_martian_primary_type() -> ::martian::MartianPrimaryType {
                let fields = <#item_ident #ty_generics as ::martian::MartianStruct>::mro_fields();
                ::martian::MartianPrimaryType::Struct(
                    ::martian::mro::StructDef::new(#item_ident_str.into(), fields)
                )
            }
        }
    ];

    proc_macro::TokenStream::from(final_token)
}

/// Custom types which are fields of a `MartianStruct` need to implement `AsMartianBlanketType`.
/// You can derive that trait on an enum or struct using `#[derive(MartianType)]`
#[proc_macro_derive(MartianType)]
pub fn martian_type(item: proc_macro::TokenStream) -> proc_macro::TokenStream {
    let input = syn::parse_macro_input!(item as DeriveInput);
    let ident = input.ident.clone();
    let (impl_generics, ty_generics, where_clause) = input.generics.split_for_impl();

    match input.data {
        Data::Union(_) => {
            syn::Error::new_spanned(
                input,
                "Usage of union is highly discouraged. MartianType cannot be derived for a Union",
            )
            .to_compile_error()
            .into()
        },
        Data::Struct(ref struct_data) => match struct_data.fields {
            Fields::Unit => {
                syn::Error::new_spanned(
                    input,
                    "MartianType cannot be derived for a unit struct. \
                    Unit structs don't store any data, so they are most likely not useful as a MartianType.",
                )
                .to_compile_error()
                .into()
            }
            Fields::Named(_) => {
                quote![
                    #[automatically_derived]
                    impl #impl_generics ::martian::AsMartianPrimaryType for #ident #ty_generics #where_clause {
                        fn as_martian_primary_type() -> ::martian::MartianPrimaryType {
                            ::martian::MartianPrimaryType::Map
                        }
                    }
                ].into()
            },
            Fields::Unnamed(_) => {
                syn::Error::new_spanned(
                    input,
                    "Using an tuple struct as an mro field is not recommended. \
                    The reason is that serde serializes unnamed structs as vectors and it can be represented as a type in martian only if all the fields serialize to the same martian type. \
                    i.e `struct Good(u8, u16, i32);` can be represented as `int[]`, but there is no martian representation for `struct Bad(u8, String, Foo)`. \
                    This property is hard to check in a procedural macro. \
                    Hence it is strongly recommended to use a named struct. \
                    Naming the fields would also improve the readability of the code.",
                )
                .to_compile_error()
                .into()
            },
        },
        Data::Enum(ref enum_data) => {
            let mut variant_type_map = HashMap::new();
            for variant in &enum_data.variants {
                let this_type = match variant.fields {
                    Fields::Named(_) => MartianPrimaryType::Map,
                    Fields::Unnamed(_) => MartianPrimaryType::Map,
                    Fields::Unit => MartianPrimaryType::Str,
                };
                variant_type_map.entry(this_type).or_insert_with(Vec::new).push(variant.ident.to_string());
            }
            match variant_type_map.len() {
                0 => { // Empty Enum
                    syn::Error::new_spanned(
                        input,
                        "MartianType cannot be derived on enums with no variants. They are most likely not useful as a MartianType."
                    )
                    .to_compile_error()
                    .into()
                },
                1 => { // All variants mape to either Str or Map, we can generate the derive
                    if variant_type_map.contains_key(&MartianPrimaryType::Str) {
                        quote![
                            #[automatically_derived]
                            impl #impl_generics ::martian::AsMartianPrimaryType for #ident #ty_generics #where_clause {
                                fn as_martian_primary_type() -> ::martian::MartianPrimaryType {
                                    ::martian::MartianPrimaryType::Str
                                }
                            }
                        ].into()
                    } else {
                        quote![
                            #[automatically_derived]
                            impl #impl_generics ::martian::AsMartianPrimaryType for #ident #ty_generics #where_clause {
                                fn as_martian_primary_type() -> ::martian::MartianPrimaryType {
                                    ::martian::MartianPrimaryType::Map
                                }
                            }
                        ].into()
                    }
                }
                2 => {
                    let map_fields = variant_type_map.get(&MartianPrimaryType::Map).unwrap().join(", ");
                    let str_fields = variant_type_map.get(&MartianPrimaryType::Str).unwrap().join(", ");
                    syn::Error::new_spanned(
                        input,
                        format!(
                            "Deriving MartianType on enum {ident} failed because some of the variants in this enum map to MartianPrimaryType::Map while other variants map to MartianPrimaryType::Str.
  1) MartianPrimaryType::Map -> [{map_fields}]
  2) MartianPrimaryType::Str -> {str_fields}
The reason this happens is because serde will deserialize different variants of an enum differently. \
As a result, we cannot assign a unique martian type for this enum. \
Consider redesigning your enum to account for this.",
                        )
                    )
                    .to_compile_error()
                    .into()
                }
                _ => unreachable!(),
            }
        },
    }
}

/// A macro to define a new struct that implements `MartianFileType` trait
///
/// Because this is a procedural macro, as of now, you can only define it
/// outside functions because they cannot be expanded to statements.
/// ```rust
/// use serde::{Serialize, Deserialize};
/// use martian_derive::martian_filetype;
/// use martian::MartianFileType;
/// martian_filetype! { TxtFile, "txt" }
/// martian_filetype! { BamIndexFile, "bam.bai" }
///
/// assert_eq!(TxtFile::extension(), "txt");
/// assert_eq!(
///     BamIndexFile::new("/path/to/folder", "filename").as_ref(),
///     std::path::Path::new("/path/to/folder/filename.bam.bai")
/// )
/// ```
#[proc_macro]
pub fn martian_filetype(item: proc_macro::TokenStream) -> proc_macro::TokenStream {
    let item2 = proc_macro2::TokenStream::from(item.clone());

    // ::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::
    // STEP 1
    // ::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::
    // Convert the tokenstream representing the inputs to the macro as a string.
    // Do incremental manual parsing instead of a single regex because we want
    // to generate compile errors that are very specific
    let input = item.to_string();

    // ::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::
    // STEP 2
    // ::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::
    // Check that the input is two items separated by a comma. Generate a compile
    // error if it is not in the expected format. First part is the struct name
    // and the second part is the extension
    let parts = input.split(',').collect::<Vec<_>>();
    if parts.len() != 2 {
        return syn::Error::new_spanned(
            item2,
            "The input to the martian_filetype! macro needs to be two items separated by a comma.
The first item is the struct name that will be generated and the second item is
the filetype extension within double quotes.
For example, martian_filetype! {TxtFile, \"txt\"}",
        )
        .to_compile_error()
        .into();
    }
    let struct_name = parts[0].trim();
    let extension = parts[1].trim();

    // ::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::
    // STEP 3
    // ::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::
    // Check that the struct name is not empty. Generate a compiler error
    // otherwise.
    let struct_ident = match syn::parse_str::<Ident>(struct_name) {
        Ok(ident) => ident,
        Err(_) => {
            return syn::Error::new_spanned(
                item2,
                format!(
                    "The first item `{struct_name}` in the martian_filetype! macro \
            should be a valid identifier that can be used as a struct name."
                ),
            )
            .to_compile_error()
            .into()
        }
    };

    // ::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::
    // STEP 5
    // ::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::
    // The struct name is in good shape now. Check that the extension is a
    // string literal enclosed in double quotes. Generate a compiler error
    // otherwise.
    if !(extension.starts_with('"') && extension.ends_with('"')) {
        return syn::Error::new_spanned(
            item2,
            "The second item in the martian_filetype! macro \
            should be a string literal enclosed in double quotes.",
        )
        .to_compile_error()
        .into();
    }

    // ::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::
    // STEP 6
    // ::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::
    // Make sure that the string literal within the quotes in the extension
    // is not empty. Generate a compiler error otherwise.
    let chars_within_quotes: Vec<_> = {
        let mut chars: Vec<_> = extension.chars().skip(1).collect();
        chars.pop();
        chars
    };
    if chars_within_quotes.is_empty() {
        return syn::Error::new_spanned(
            item2,
            "The extension for a filetype cannot be empty. \
                Consider using a PathBuf for filenames without any extension.",
        )
        .to_compile_error()
        .into();
    }

    // ::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::
    // STEP 7
    // ::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::
    // Make sure that the extension specified but does not start or end with a
    // dot (.). Generate a compiler error otherwise.
    if chars_within_quotes[0] == '.' {
        return syn::Error::new_spanned(
            item2,
            "No need to specify the leading dot(.) in the extension",
        )
        .to_compile_error()
        .into();
    }
    if *chars_within_quotes.last().unwrap() == '.' {
        return syn::Error::new_spanned(item2, "Extensions cannot end in a dot(.)")
            .to_compile_error()
            .into();
    }

    // ::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::
    // STEP 8
    // ::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::
    // Make sure that the extension is ascii alphanumeric or a dot (.). We have
    // already checked for leading/trailing dots
    for (i, c) in chars_within_quotes.iter().enumerate() {
        if !((i > 0 && (c.is_ascii_alphanumeric() || *c == '.')) || c.is_ascii_alphabetic()) {
            return syn::Error::new_spanned(
                    item2,
                    format!(
                        "The extension `{extension}` in the martian_filetype! macro \
                        should be alphanumeric (internal dots(.) are okay) starting with an alphabet.\
                        \nFound invalid character `{c}` at position {i}"))
                .to_compile_error()
                .into();
        }
    }

    // ::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::
    // STEP 9
    // ::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::::
    // Now we are ready to actually generate the code.
    let extension: String = chars_within_quotes.iter().collect();
    quote![
        #[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
        pub struct #struct_ident(::std::path::PathBuf);
        #[automatically_derived]
        impl ::martian::MartianFileType for #struct_ident {
            /// Returns the extension of this MartianFileType.
            fn extension() -> String {
                #extension.into()
            }

            /// Creates a MartianFileType from a directory path and a filename.
            fn new(
                file_path: impl ::std::convert::AsRef<::std::path::Path>,
                file_name: impl ::std::convert::AsRef<::std::path::Path>,
            ) -> Self {
                let path = ::martian::utils::make_path(
                    file_path.as_ref(),
                    file_name.as_ref(),
                    Self::extension(),
                );
                #struct_ident(path)
            }
        }

        #[automatically_derived]
        impl ::std::convert::AsRef<::std::path::Path> for #struct_ident {
            /// Coerces this MartianFileType to a Path slice.
            fn as_ref(&self) -> &::std::path::Path {
                &self.0
            }
        }

        #[automatically_derived]
        impl ::std::ops::Deref for #struct_ident {
            type Target = ::std::path::Path;
            /// Dereferences this MartianFileType to a Path slice.
            fn deref(&self) -> &::std::path::Path {
                &self.0
            }
        }

        #[automatically_derived]
        impl<T> ::std::convert::From<T> for #struct_ident
        where
            ::std::path::PathBuf: ::std::convert::From<T>,
        {
            /// Convert a PathBuf (or something convertible to a PathBuf) into this MartianFileType.
            fn from(source: T) -> Self {
                ::martian::MartianFileType::from_path(::std::path::PathBuf::from(source).as_ref())
            }
        }
    ]
    .into()
}

#[cfg(test)]
mod tests {
    use super::*;
    // See https://docs.rs/trybuild/1.0.9/trybuild/ on how this test setup works
    // run `cargo test` with the environment variable `TRYBUILD=overwrite` to regenerate the
    // expected output in case you change the error message.
    // You should only use one test function.
    #[test]
    fn ui() {
        let t = trybuild::TestCases::new();
        t.compile_fail("tests/ui_make_mro/*.rs");
        t.compile_fail("tests/ui_martian_struct/*.rs");
        t.compile_fail("tests/ui_martian_type/*.rs");
        t.compile_fail("tests/ui_martian_filetype/*.rs");
    }

    #[test]
    fn test_attr_parse() {
        assert!("".parse::<MakeMroAttr>() == Ok(MakeMroAttr::default()));
        assert!("foo".parse::<MakeMroAttr>().is_err());
        assert!("mem_gb".parse::<MakeMroAttr>().is_err());
        assert!("mem_gb=f".parse::<MakeMroAttr>().is_err());
        assert!(
            "mem_gb=10".parse::<MakeMroAttr>().unwrap()
                == MakeMroAttr {
                    mem_gb: Some(10),
                    ..Default::default()
                }
        );
        assert!("mem_gb=10, mem_gb=5".parse::<MakeMroAttr>().is_err());
        assert!("mem_gb=10, thread=5".parse::<MakeMroAttr>().is_err());
        assert!(
            "mem_gb=10, threads=-1, volatile=strict"
                .parse::<MakeMroAttr>()
                .unwrap()
                == MakeMroAttr {
                    mem_gb: Some(10),
                    threads: Some(-1),
                    volatile: Some(Volatile::Strict),
                    ..Default::default()
                }
        );
        assert!(
            "mem_gb=10, threads=- 1, volatile=strict"
                .parse::<MakeMroAttr>()
                .unwrap()
                == MakeMroAttr {
                    mem_gb: Some(10),
                    threads: Some(-1),
                    volatile: Some(Volatile::Strict),
                    ..Default::default()
                }
        );
        assert!(
            "stage_name=MY_STAGE".parse::<MakeMroAttr>().unwrap()
                == MakeMroAttr {
                    stage_name: Some("MY_STAGE".into()),
                    ..Default::default()
                }
        );
    }
}
