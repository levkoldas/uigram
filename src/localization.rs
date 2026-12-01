//! Concurrent Fluent catalogs. Formatted values are literal Telegram text, never markup.
use crate::text::Text;
use fluent_bundle::{FluentArgs, FluentResource, concurrent::FluentBundle};
use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet, btree_map::Entry};
use thiserror::Error;
use unic_langid::LanguageIdentifier;

pub use fluent_bundle;
pub use unic_langid;

#[derive(Debug, Error)]
pub enum LocalizationError {
    #[error("invalid language identifier: {0}")]
    Locale(String),
    #[error("invalid Fluent resource: {0}")]
    Resource(String),
    #[error("missing translation: {0}")]
    Missing(String),
    #[error("Fluent formatting failed: {0}")]
    Format(String),
}

pub struct CatalogBuilder {
    resources: BTreeMap<LanguageIdentifier, LocaleResources>,
    fallback: Vec<String>,
    use_isolating: bool,
}

struct LocaleResources {
    first: FluentResource,
    // A locale with one resource needs no staging vector allocation.
    additional: Vec<FluentResource>,
}

impl Default for CatalogBuilder {
    fn default() -> Self {
        Self {
            resources: BTreeMap::new(),
            fallback: Vec::new(),
            use_isolating: true,
        }
    }
}

impl CatalogBuilder {
    /// Parse and stage one resource. Duplicate entries are rejected by [`Self::build`].
    pub fn add(
        &mut self,
        locale: &str,
        ftl: impl Into<String>,
    ) -> Result<&mut Self, LocalizationError> {
        let locale = parse_locale(locale)?;
        let resource = FluentResource::try_new(ftl.into())
            .map_err(|(_, errors)| LocalizationError::Resource(format!("{errors:?}")))?;
        match self.resources.entry(locale) {
            Entry::Vacant(entry) => {
                entry.insert(LocaleResources {
                    first: resource,
                    additional: Vec::new(),
                });
            }
            Entry::Occupied(mut entry) => entry.get_mut().additional.push(resource),
        }
        Ok(self)
    }
    /// Try these registered locales in order after the requested locale and its parents.
    pub fn fallback(mut self, locales: impl IntoIterator<Item = impl Into<String>>) -> Self {
        self.fallback = locales.into_iter().map(Into::into).collect();
        self
    }
    /// Configure Fluent placeable isolation. Defaults to true for bidirectional text.
    pub fn use_isolating(mut self, enabled: bool) -> Self {
        self.use_isolating = enabled;
        self
    }

    /// Build the catalog and register Fluent's supported FTL built-ins.
    pub fn build(self) -> Result<Catalog, LocalizationError> {
        let mut catalog = Catalog {
            bundles: Vec::with_capacity(self.resources.len()),
            fallback: Vec::new(),
        };
        // The builder's map yields bundles in identifier order, so their
        // locale tags are the only lookup keys the catalog needs.
        for (locale, resources) in self.resources {
            let mut bundle = FluentBundle::new_concurrent(vec![locale]);
            bundle.set_use_isolating(self.use_isolating);
            bundle
                .add_builtins()
                .map_err(|error| LocalizationError::Resource(error.to_string()))?;
            for resource in std::iter::once(resources.first).chain(resources.additional) {
                bundle
                    .add_resource(resource)
                    .map_err(|errors| LocalizationError::Resource(format!("{errors:?}")))?;
            }
            catalog.bundles.push(bundle);
        }
        let mut seen = BTreeSet::new();
        for locale in self.fallback {
            let locale = parse_locale(&locale)?;
            let index = catalog
                .bundle_index(&locale)
                .ok_or_else(|| LocalizationError::Locale(locale.to_string()))?;
            if seen.insert(index) {
                catalog.fallback.push(index);
            }
        }
        Ok(catalog)
    }
}

fn parse_locale(locale: &str) -> Result<LanguageIdentifier, LocalizationError> {
    locale
        .parse()
        .map_err(|_| LocalizationError::Locale(locale.into()))
}

pub struct Catalog {
    bundles: Vec<FluentBundle<FluentResource>>,
    fallback: Vec<usize>,
}

pub struct Translation<'a> {
    /// Literal output. Plain patterns can borrow directly from the catalog.
    pub text: Cow<'a, str>,
    /// The bundle's actual locale, which may differ from the request.
    pub locale: &'a LanguageIdentifier,
    pub used_fallback: bool,
}

impl From<Translation<'_>> for Text {
    fn from(translation: Translation<'_>) -> Self {
        Self::plain(translation.text.into_owned())
    }
}

impl Catalog {
    fn bundle_index(&self, locale: &LanguageIdentifier) -> Option<usize> {
        self.bundles
            .binary_search_by(|bundle| bundle.locales[0].cmp(locale))
            .ok()
    }

    /// Parse a Unicode language identifier (without extensions) and format literal Telegram text.
    /// An invalid identifier is an error, not a request for the configured fallback.
    pub fn format(
        &self,
        locale: &str,
        key: &str,
        args: Option<&FluentArgs<'_>>,
    ) -> Result<Translation<'_>, LocalizationError> {
        self.format_for(&parse_locale(locale)?, key, args)
    }

    /// Search the exact locale, then drop all variants, the region, and the
    /// script in that order before trying explicitly configured fallbacks.
    /// Use `message` for a value or `message.attribute` for an attribute. Skip missing
    /// patterns, but never hide a formatting error from a pattern that was found.
    pub fn format_for(
        &self,
        requested: &LanguageIdentifier,
        key: &str,
        args: Option<&FluentArgs<'_>>,
    ) -> Result<Translation<'_>, LocalizationError> {
        // Canonical Unicode identifiers sort variants, so a prefix of that
        // sorted set is not necessarily a valid or appropriate locale parent.
        let parents = [
            (requested.variants().len() != 0).then_some((requested.script, requested.region)),
            requested.region.map(|_| (requested.script, None)),
            requested.script.map(|_| (None, None)),
        ];
        let candidates = std::iter::once_with(|| self.bundle_index(requested))
            .chain(parents.into_iter().flatten().map(|(script, region)| {
                self.bundle_index(&LanguageIdentifier::from_parts(
                    requested.language,
                    script,
                    region,
                    &[],
                ))
            }))
            .flatten()
            .chain(self.fallback.iter().copied().filter(|&index| {
                let locale = &self.bundles[index].locales[0];
                !is_locale_or_parent(locale, requested)
            }));
        let (id, attribute) = key
            .split_once('.')
            .map(|(a, b)| (a, Some(b)))
            .unwrap_or((key, None));
        for index in candidates {
            let bundle = &self.bundles[index];
            let Some(message) = bundle.get_message(id) else {
                continue;
            };
            let pattern = if let Some(name) = attribute {
                message.get_attribute(name).map(|a| a.value())
            } else {
                message.value()
            };
            let Some(pattern) = pattern else {
                continue;
            };
            let mut errors = Vec::new();
            let text = bundle.format_pattern(pattern, args, &mut errors);
            if !errors.is_empty() {
                return Err(LocalizationError::Format(format!("{errors:?}")));
            }
            let locale = &bundle.locales[0];
            return Ok(Translation {
                text,
                used_fallback: locale != requested,
                locale,
            });
        }
        Err(LocalizationError::Missing(key.into()))
    }
}

fn is_locale_or_parent(locale: &LanguageIdentifier, requested: &LanguageIdentifier) -> bool {
    if locale.language != requested.language {
        return false;
    }
    if locale.variants().len() != 0 {
        return locale == requested;
    }
    if locale.region.is_some() {
        return locale.region == requested.region && locale.script == requested.script;
    }
    locale.script.is_none() || locale.script == requested.script
}
