//! `#[deja::auto(host = <Host>)]`: the automatic replace boundary.
//!
//! The attribute wraps the function it is put on and holds no rule about which functions
//! deserve it. It records the call's arguments and result through the named host, and on
//! replay returns the recorded result in place of running the body when that result can be
//! rebuilt. See `deja::auto`.
//!
//! Arguments:
//! - `host = <path>`: the host's `deja::auto::Host`. Required.
//! - `site = "<name>"`: the call site's name, for a method whose bare name is shared by other
//!   methods of its module. Defaults to the function's name.
//! - `makes`: the function makes a protected value out of plain input, so its recorded
//!   arguments are passed to the host's `conceal_input`.
//!
//! A function it cannot wrap is a compile error, not a silent pass-through: `const fn`, a
//! function returning `impl Trait`, and a function with no body.

use proc_macro2::TokenStream;
use quote::{quote, ToTokens};
use syn::{
    parse::{Parse, ParseStream},
    FnArg, GenericArgument, Ident, ItemFn, LitStr, Pat, Path, PathArguments, ReturnType, Token,
    Type, TypeParamBound,
};

pub struct AutoArgs {
    host: Path,
    site: Option<LitStr>,
    makes: bool,
}

impl Parse for AutoArgs {
    fn parse(input: ParseStream<'_>) -> syn::Result<Self> {
        let (mut host, mut site, mut makes) = (None, None, false);
        while !input.is_empty() {
            let name: Ident = input.parse()?;
            match name.to_string().as_str() {
                "host" => {
                    input.parse::<Token![=]>()?;
                    host = Some(input.parse()?);
                }
                "site" => {
                    input.parse::<Token![=]>()?;
                    site = Some(input.parse()?);
                }
                "makes" => makes = true,
                other => {
                    return Err(syn::Error::new_spanned(
                        &name,
                        format!("unknown `deja::auto` argument `{other}`; expected `host`, `site` or `makes`"),
                    ))
                }
            }
            if !input.is_empty() {
                input.parse::<Token![,]>()?;
            }
        }
        let host = host.ok_or_else(|| input.error("`deja::auto` needs `host = <path>`"))?;
        Ok(Self { host, site, makes })
    }
}

/// `X` when `ty` is `Pin<Box<dyn Future<Output = X> ..>>`: the shape `#[async_trait]` gives a
/// method before this attribute sees it.
fn boxed_future_output(ty: &Type) -> Option<&Type> {
    fn last_generic<'a>(ty: &'a Type, name: &str) -> Option<&'a Type> {
        let Type::Path(path) = ty else { return None };
        let segment = path.path.segments.last()?;
        if segment.ident != name {
            return None;
        }
        let PathArguments::AngleBracketed(arguments) = &segment.arguments else {
            return None;
        };
        arguments.args.iter().find_map(|argument| match argument {
            GenericArgument::Type(ty) => Some(ty),
            _ => None,
        })
    }
    let Type::TraitObject(object) = last_generic(last_generic(ty, "Pin")?, "Box")? else {
        return None;
    };
    object.bounds.iter().find_map(|bound| {
        let TypeParamBound::Trait(bound) = bound else {
            return None;
        };
        let segment = bound.path.segments.last()?;
        if segment.ident != "Future" {
            return None;
        }
        let PathArguments::AngleBracketed(arguments) = &segment.arguments else {
            return None;
        };
        arguments.args.iter().find_map(|argument| match argument {
            GenericArgument::AssocType(output) if output.ident == "Output" => Some(&output.ty),
            _ => None,
        })
    })
}

fn contains_impl_trait(ty: &Type) -> bool {
    ty.to_token_stream()
        .into_iter()
        .any(|token| matches!(&token, proc_macro2::TokenTree::Ident(ident) if ident == "impl"))
        || matches!(ty, Type::ImplTrait(_))
}

pub fn generate(args: AutoArgs, func: ItemFn) -> TokenStream {
    let ItemFn {
        attrs,
        vis,
        sig,
        block,
    } = &func;
    let refuse = |message: &str| syn::Error::new_spanned(&sig.ident, message).to_compile_error();

    if sig.constness.is_some() {
        return refuse("`deja::auto` cannot wrap a `const fn`");
    }
    let unit: Type = syn::parse_quote!(());
    let declared: &Type = match &sig.output {
        ReturnType::Default => &unit,
        ReturnType::Type(_, ty) => ty,
    };
    let boxed = if sig.asyncness.is_none() {
        boxed_future_output(declared)
    } else {
        None
    };
    let result_ty = boxed.unwrap_or(declared);
    if contains_impl_trait(result_ty) {
        return refuse("`deja::auto` cannot wrap a function that returns `impl Trait`");
    }

    // A result that borrows cannot be rebuilt from a recording, and a closure around the body
    // would lose the coercions its return sites rely on. Such a function is left as it is: it
    // always runs.
    let borrows_result = result_ty.to_token_stream().into_iter().any(|token| {
        matches!(&token, proc_macro2::TokenTree::Punct(punct) if matches!(punct.as_char(), '&' | '\''))
    }) || result_ty.to_token_stream().to_string().contains('&');
    if borrows_result {
        return quote! { #func };
    }

    let host = &args.host;
    let makes = args.makes;
    let site = args
        .site
        .as_ref()
        .map_or_else(|| sig.ident.to_string(), LitStr::value);
    let syntax_hash = crate::instrument::syntactic_hash(&format!("auto::{site}"));

    // Every argument that has a name, and the receiver.
    let captures = sig.inputs.iter().filter_map(|input| match input {
        FnArg::Receiver(_) => Some(quote! {
            __deja_map.insert(
                "self".to_string(),
                (&&::deja::auto::Arg::<#host, _>::new(&self)).deja_auto_arg(&mut __deja_given),
            );
        }),
        FnArg::Typed(typed) => match typed.pat.as_ref() {
            Pat::Ident(pat) if pat.ident != "_" => {
                let ident = &pat.ident;
                let key = ident.to_string();
                // An argument that is compiled out is not captured either.
                let cfgs = typed.attrs.iter().filter(|attr| attr.path().is_ident("cfg"));
                Some(quote! {
                    #(#cfgs)*
                    __deja_map.insert(
                        #key.to_string(),
                        (&&::deja::auto::Arg::<#host, _>::new(&#ident)).deja_auto_arg(&mut __deja_given),
                    );
                })
            }
            _ => None,
        },
    });

    // Built only for a call that is observed. A capture that panics leaves the call as plain
    // code.
    let prep = quote! {
        let __deja_prep = if ::deja::__private::observation_is_active() && !::deja::auto::busy() {
            let __deja_caller = ::std::panic::Location::caller();
            ::std::panic::catch_unwind(::std::panic::AssertUnwindSafe(|| {
                #[allow(unused_imports)]
                use ::deja::auto::{ArgBySerde as _, ArgByType as _};
                let _deja_capturing = ::deja::auto::Capturing::enter();
                let mut __deja_map = ::deja::auto::serde_json::Map::new();
                let mut __deja_given = ::std::vec::Vec::new();
                #(#captures)*
                let __deja_scope: ::std::string::String = format!("{}::{}", ::std::module_path!(), #site);
                let __deja_correlation = ::deja::__private::current_correlation_id();
                let __deja_identity = ::deja::__private::CallsiteIdentity {
                    version: 1,
                    source: ::deja::__private::CallsiteSource::SyntacticHash,
                    id: ::std::option::Option::None,
                    scope: ::std::option::Option::Some(__deja_scope.clone()),
                    occurrence: ::deja::__private::next_boundary_occurrence(
                        __deja_correlation.as_deref(),
                        ::deja::__private::CallsiteSource::SyntacticHash,
                        ::std::option::Option::Some(__deja_scope.as_str()),
                    ),
                    caller_function: ::std::option::Option::Some(::std::module_path!().to_string()),
                    lexical_path: ::std::option::Option::Some(::std::module_path!().to_string()),
                    syntax_hash: ::std::option::Option::Some(#syntax_hash),
                    span_path: ::deja::__private::current_span_path(),
                    span_instance: ::deja::__private::current_span_instance(),
                };
                (
                    ::deja::__private::CrossingObservation::with_correlation(
                        ::deja::__private::BoundarySpec::new(
                            ::deja::auto::BOUNDARY,
                            ::std::module_path!(),
                            #site,
                        ),
                        __deja_identity,
                        __deja_caller,
                        ::std::option::Option::None,
                    ),
                    ::deja::auto::serde_json::Value::Object(__deja_map),
                    __deja_given,
                )
            }))
            .ok()
        } else {
            ::std::option::Option::None
        };
    };
    // A function that takes `&mut` changes what its caller holds. A recorded result cannot
    // stand in for that change, so such a call is recorded but always runs.
    let never_replaced = sig.inputs.iter().any(|input| match input {
        FnArg::Receiver(receiver) => receiver.mutability.is_some() && receiver.reference.is_some(),
        FnArg::Typed(typed) => {
            let ty = typed.ty.to_token_stream().to_string();
            ty.contains("& mut") || ty.contains("&mut")
        }
    });
    let rebuild = if never_replaced {
        quote! { |_| ::std::option::Option::None }
    } else {
        quote! {
        |__deja_recorded: ::deja::auto::serde_json::Value| -> ::std::option::Option<#result_ty> {
            #[allow(unused_imports)]
            use ::deja::auto::{OutNever as _, OutOk as _, OutWhole as _};
            (&&&::deja::auto::Out::<#host, #result_ty>::new()).deja_auto_rebuild(__deja_recorded)
        }
        }
    };
    let capture = if never_replaced {
        quote! {
            |_, __deja_args: &mut ::deja::auto::serde_json::Value| -> ::std::option::Option<::deja::auto::serde_json::Value> {
                if #makes {
                    <#host as ::deja::auto::Host>::conceal_input::<()>(__deja_args, ::std::option::Option::None);
                }
                ::std::option::Option::None
            }
        }
    } else {
        quote! {
        |__deja_out: &#result_ty, __deja_args: &mut ::deja::auto::serde_json::Value|
            -> ::std::option::Option<::deja::auto::serde_json::Value>
        {
            #[allow(unused_imports)]
            use ::deja::auto::{OutNever as _, OutOk as _, OutWhole as _};
            (&&&::deja::auto::Out::<#host, #result_ty>::new())
                .deja_auto_capture(__deja_out, __deja_args, #makes, &__deja_given)
        }
        }
    };
    let annotation = quote!(-> #result_ty);

    // The body is emitted once, as a closure both branches call.
    let body = if sig.asyncness.is_some() {
        quote! {
            #prep
            #[allow(unused_mut)]
            let mut __deja_run = || async move #block;
            match __deja_prep {
                ::std::option::Option::Some((__deja_observation, __deja_args, __deja_given)) => {
                    ::deja::auto::dispatch_auto_async(
                        __deja_observation,
                        move || __deja_args,
                        __deja_run,
                        #rebuild,
                        #capture,
                    )
                    .await
                }
                ::std::option::Option::None => __deja_run().await,
            }
        }
    } else if boxed.is_some() {
        quote! {
            #prep
            #[allow(unused_mut)]
            let mut __deja_run = move || #block;
            match __deja_prep {
                ::std::option::Option::Some((__deja_observation, __deja_args, __deja_given)) => {
                    ::std::boxed::Box::pin(async move {
                        ::deja::auto::dispatch_auto_async(
                            __deja_observation,
                            move || __deja_args,
                            __deja_run,
                            #rebuild,
                            #capture,
                        )
                        .await
                    })
                }
                ::std::option::Option::None => __deja_run(),
            }
        }
    } else {
        quote! {
            #prep
            #[allow(unused_mut)]
            let mut __deja_run = || #annotation #block;
            match __deja_prep {
                ::std::option::Option::Some((__deja_observation, __deja_args, __deja_given)) => {
                    ::deja::auto::dispatch_auto(
                        __deja_observation,
                        move || __deja_args,
                        __deja_run,
                        #rebuild,
                        #capture,
                    )
                }
                ::std::option::Option::None => __deja_run(),
            }
        }
    };

    quote! {
        #(#attrs)*
        #vis #sig {
            #body
        }
    }
}
