// Go's encoding/json compares struct fields by Unicode simple fold after an
// exact lookup. For these ASCII field names, only long s and Kelvin sign have
// non-ASCII equivalents. The visitor reads fields in wire order to retain Go's
// behavior for duplicate fields and null assignments.
pub(super) fn field_matches(key: &str, field: &str) -> bool {
    key.chars()
        .map(|c| match c {
            'ſ' => 's',
            'K' => 'k',
            c => c.to_ascii_lowercase(),
        })
        .eq(field.chars().map(|c| c.to_ascii_lowercase()))
}

macro_rules! go_json_fields {
    ($ty:ident { $($name:literal => $field:ident : $kind:ident),+ $(,)? }) => {
        impl<'de> serde::Deserialize<'de> for $ty {
            fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
                struct Fields;

                impl<'de> serde::de::Visitor<'de> for Fields {
                    type Value = $ty;

                    fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                        f.write_str(concat!("an object for ", stringify!($ty)))
                    }

                    fn visit_map<M: serde::de::MapAccess<'de>>(
                        self,
                        mut map: M,
                    ) -> Result<Self::Value, M::Error> {
                        let mut value = $ty::default();
                        while let Some(key) = map.next_key::<String>()? {
                            match key {
                                $(ref key if super::json::field_matches(key, $name) => {
                                    super::json::go_json_fields!(@read map, value.$field, $kind);
                                })+
                                _ => { map.next_value::<serde::de::IgnoredAny>()?; }
                            }
                        }
                        Ok(value)
                    }
                }

                deserializer.deserialize_map(Fields)
            }
        }
    };
    (@read $map:ident, $value:expr, scalar) => {
        if let Some(field) = $map.next_value::<Option<_>>()? {
            $value = field;
        }
    };
    (@read $map:ident, $value:expr, pointer) => {
        $value = $map.next_value()?;
    };
    (@read $map:ident, $value:expr, list) => {
        $value = super::json::read_list(&mut $map)?.unwrap_or_default();
    };
    (@read $map:ident, $value:expr, optional_list) => {
        $value = super::json::read_list(&mut $map)?;
    };
    (@read $map:ident, $value:expr, map) => {
        match $map.next_value::<Option<std::collections::BTreeMap<
            String,
            Option<std::collections::BTreeMap<String, Option<String>>>,
        >>>()? {
            Some(entries) => $value.get_or_insert_with(Default::default).extend(
                entries.into_iter().map(|(key, fields)| {
                    let fields = fields.unwrap_or_default().into_iter()
                        .map(|(key, value)| (key, value.unwrap_or_default()))
                        .collect();
                    (key, fields)
                }),
            ),
            None => $value = None,
        }
    };
}

pub(super) use go_json_fields;

pub(super) fn read_list<'de, M, T>(map: &mut M) -> Result<Option<Vec<T>>, M::Error>
where
    M: serde::de::MapAccess<'de>,
    T: serde::Deserialize<'de> + Default,
{
    Ok(map
        .next_value::<Option<Vec<Option<T>>>>()?
        .map(|items| items.into_iter().map(Option::unwrap_or_default).collect()))
}
