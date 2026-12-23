#![no_std]
#![forbid(unsafe_code)]

extern crate alloc;

pub mod agent_os;
mod ansi;
mod design;
pub mod driver;
pub mod events;
mod identity;
mod path;
mod personal;
pub use personal::{Budget, Daily, ManualText};
mod policy;
mod policy_parse;
mod policy_shell;
mod secret;
mod terminal_line;
mod terminal_policy;
pub mod usage;

pub use agent_os::{
    CapMask, CommandDecision, ContextMode, GoalId, GoalState, GoalTransitionError,
    InvalidAgentOsValue, IsolationMode, PermissionMode, ProcessId, ProcessKind, ProcessState,
    ProcessTransitionError, ReviewFinding, ReviewVerdict, ReviewVerdictStatus, TranscriptKind,
    transition_goal_state, transition_process_state,
};
pub use ansi::strip_ansi;
pub use design::{is_valid_design_note, is_valid_design_screenshot};
pub use driver::{DriverEvent, DriverNoticeLevel, EndReason, ExecKey};
pub use events::{
    MAX_WORKSPACE_EVENT_PAYLOAD_BYTES, NewWorkspaceEvent, ResyncReason, WorkspaceEventHead,
    WorkspaceEventKind, WorkspaceEventRecord,
};
pub use identity::{InvalidId, SafeId, WorkspaceId};
pub use path::{
    ConfinedRelPath, PathError, content_etag, git_sensitive_name, private_env, sensitive_name,
};
pub use policy::is_catastrophic_command;
pub use secret::RedactedSecret;
pub use terminal_line::{Line, TerminalLine};
pub use terminal_policy::{CommandRisk, review_command};
pub use usage::{
    InvalidUsageValue, UsageAggregateCounts, UsageCharge, UsagePrecision, UsageReport,
    UsageSettlement,
};

#[cfg(test)]
mod test_support {
    use alloc::string::{String, ToString};
    use alloc::vec;
    use alloc::vec::Vec;
    use core::fmt;
    use serde::Deserialize;
    use serde::de::{
        self, DeserializeSeed, Deserializer, EnumAccess, MapAccess, VariantAccess, Visitor,
    };
    use serde::ser::{
        self, Serialize, SerializeMap, SerializeSeq, SerializeStruct, SerializeStructVariant,
        SerializeTuple, SerializeTupleStruct, SerializeTupleVariant, Serializer,
    };

    #[derive(Clone, Debug, PartialEq, Eq)]
    pub(crate) struct TestError(pub String);

    impl fmt::Display for TestError {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str(&self.0)
        }
    }

    impl core::error::Error for TestError {}

    impl ser::Error for TestError {
        fn custom<T: fmt::Display>(msg: T) -> Self {
            Self(msg.to_string())
        }
    }

    impl de::Error for TestError {
        fn custom<T: fmt::Display>(msg: T) -> Self {
            Self(msg.to_string())
        }
    }

    #[derive(Clone, Debug, PartialEq)]
    enum TestValue {
        Unit,
        Bool(bool),
        Int(i64),
        UInt(u64),
        Str(String),
        Seq(Vec<TestValue>),
        Map(Vec<(String, TestValue)>),
    }

    pub(crate) fn roundtrip<T>(value: &T) -> Result<T, TestError>
    where
        T: Serialize + for<'de> Deserialize<'de>,
    {
        let encoded = value.serialize(TestSerializer)?;
        T::deserialize(encoded)
    }

    struct TestSerializer;

    type SerResult = Result<TestValue, TestError>;

    impl Serializer for TestSerializer {
        type Ok = TestValue;
        type Error = TestError;
        type SerializeSeq = SeqSerializer;
        type SerializeTuple = SeqSerializer;
        type SerializeTupleStruct = SeqSerializer;
        type SerializeTupleVariant = UnsupportedCompound;
        type SerializeMap = MapSerializer;
        type SerializeStruct = StructSerializer;
        type SerializeStructVariant = StructVariantSerializer;

        fn serialize_bool(self, v: bool) -> SerResult {
            Ok(TestValue::Bool(v))
        }
        fn serialize_i8(self, v: i8) -> SerResult {
            Ok(TestValue::Int(i64::from(v)))
        }
        fn serialize_i16(self, v: i16) -> SerResult {
            Ok(TestValue::Int(i64::from(v)))
        }
        fn serialize_i32(self, v: i32) -> SerResult {
            Ok(TestValue::Int(i64::from(v)))
        }
        fn serialize_i64(self, v: i64) -> SerResult {
            Ok(TestValue::Int(v))
        }
        fn serialize_i128(self, v: i128) -> SerResult {
            i64::try_from(v)
                .map(TestValue::Int)
                .map_err(|_| TestError(String::from("i128 out of range")))
        }
        fn serialize_u8(self, v: u8) -> SerResult {
            Ok(TestValue::UInt(u64::from(v)))
        }
        fn serialize_u16(self, v: u16) -> SerResult {
            Ok(TestValue::UInt(u64::from(v)))
        }
        fn serialize_u32(self, v: u32) -> SerResult {
            Ok(TestValue::UInt(u64::from(v)))
        }
        fn serialize_u64(self, v: u64) -> SerResult {
            Ok(TestValue::UInt(v))
        }
        fn serialize_u128(self, v: u128) -> SerResult {
            u64::try_from(v)
                .map(TestValue::UInt)
                .map_err(|_| TestError(String::from("u128 out of range")))
        }
        fn serialize_f32(self, _v: f32) -> SerResult {
            Err(TestError(String::from("floats unsupported")))
        }
        fn serialize_f64(self, _v: f64) -> SerResult {
            Err(TestError(String::from("floats unsupported")))
        }
        fn serialize_char(self, v: char) -> SerResult {
            Ok(TestValue::Str(v.to_string()))
        }
        fn serialize_str(self, v: &str) -> SerResult {
            Ok(TestValue::Str(v.into()))
        }
        fn serialize_bytes(self, _v: &[u8]) -> SerResult {
            Err(TestError(String::from("bytes unsupported")))
        }
        fn serialize_none(self) -> SerResult {
            Ok(TestValue::Unit)
        }
        fn serialize_some<T: ?Sized + Serialize>(self, value: &T) -> SerResult {
            value.serialize(self)
        }
        fn serialize_unit(self) -> SerResult {
            Ok(TestValue::Unit)
        }
        fn serialize_unit_struct(self, _name: &'static str) -> SerResult {
            Ok(TestValue::Unit)
        }
        fn serialize_unit_variant(
            self,
            _name: &'static str,
            _idx: u32,
            variant: &'static str,
        ) -> SerResult {
            Ok(TestValue::Str(variant.into()))
        }
        fn serialize_newtype_struct<T: ?Sized + Serialize>(
            self,
            _name: &'static str,
            value: &T,
        ) -> SerResult {
            value.serialize(self)
        }
        fn serialize_newtype_variant<T: ?Sized + Serialize>(
            self,
            _name: &'static str,
            _idx: u32,
            variant: &'static str,
            value: &T,
        ) -> SerResult {
            Ok(TestValue::Map(vec![(
                variant.into(),
                value.serialize(self)?,
            )]))
        }
        fn serialize_seq(self, len: Option<usize>) -> Result<Self::SerializeSeq, TestError> {
            Ok(SeqSerializer::new(len.unwrap_or(0)))
        }
        fn serialize_tuple(self, len: usize) -> Result<Self::SerializeTuple, TestError> {
            Ok(SeqSerializer::new(len))
        }
        fn serialize_tuple_struct(
            self,
            _name: &'static str,
            len: usize,
        ) -> Result<Self::SerializeTupleStruct, TestError> {
            Ok(SeqSerializer::new(len))
        }
        fn serialize_tuple_variant(
            self,
            _name: &'static str,
            _idx: u32,
            _variant: &'static str,
            _len: usize,
        ) -> Result<Self::SerializeTupleVariant, TestError> {
            Err(TestError(String::from("tuple variants unsupported")))
        }
        fn serialize_map(self, _len: Option<usize>) -> Result<Self::SerializeMap, TestError> {
            Ok(MapSerializer::default())
        }
        fn serialize_struct(
            self,
            _name: &'static str,
            _len: usize,
        ) -> Result<Self::SerializeStruct, TestError> {
            Ok(StructSerializer::default())
        }
        fn serialize_struct_variant(
            self,
            _name: &'static str,
            _idx: u32,
            variant: &'static str,
            _len: usize,
        ) -> Result<Self::SerializeStructVariant, TestError> {
            Ok(StructVariantSerializer {
                variant,
                fields: Vec::new(),
            })
        }
    }

    struct SeqSerializer {
        items: Vec<TestValue>,
    }

    impl SeqSerializer {
        fn new(len: usize) -> Self {
            Self {
                items: Vec::with_capacity(len),
            }
        }
    }

    impl SerializeSeq for SeqSerializer {
        type Ok = TestValue;
        type Error = TestError;
        fn serialize_element<T: ?Sized + Serialize>(&mut self, value: &T) -> Result<(), TestError> {
            self.items.push(value.serialize(TestSerializer)?);
            Ok(())
        }
        fn end(self) -> SerResult {
            Ok(TestValue::Seq(self.items))
        }
    }

    impl SerializeTuple for SeqSerializer {
        type Ok = TestValue;
        type Error = TestError;
        fn serialize_element<T: ?Sized + Serialize>(&mut self, value: &T) -> Result<(), TestError> {
            self.items.push(value.serialize(TestSerializer)?);
            Ok(())
        }
        fn end(self) -> SerResult {
            Ok(TestValue::Seq(self.items))
        }
    }

    impl SerializeTupleStruct for SeqSerializer {
        type Ok = TestValue;
        type Error = TestError;
        fn serialize_field<T: ?Sized + Serialize>(&mut self, value: &T) -> Result<(), TestError> {
            self.items.push(value.serialize(TestSerializer)?);
            Ok(())
        }
        fn end(self) -> SerResult {
            Ok(TestValue::Seq(self.items))
        }
    }

    struct UnsupportedCompound;

    impl SerializeTupleVariant for UnsupportedCompound {
        type Ok = TestValue;
        type Error = TestError;
        fn serialize_field<T: ?Sized + Serialize>(&mut self, _value: &T) -> Result<(), TestError> {
            Err(TestError(String::from("tuple variants unsupported")))
        }
        fn end(self) -> SerResult {
            Err(TestError(String::from("tuple variants unsupported")))
        }
    }

    #[derive(Default)]
    struct MapSerializer {
        entries: Vec<(String, TestValue)>,
        key: Option<String>,
    }

    impl SerializeMap for MapSerializer {
        type Ok = TestValue;
        type Error = TestError;
        fn serialize_key<T: ?Sized + Serialize>(&mut self, key: &T) -> Result<(), TestError> {
            match key.serialize(TestSerializer)? {
                TestValue::Str(key) => {
                    self.key = Some(key);
                    Ok(())
                }
                _ => Err(TestError(String::from("map keys must be strings"))),
            }
        }
        fn serialize_value<T: ?Sized + Serialize>(&mut self, value: &T) -> Result<(), TestError> {
            let key = self
                .key
                .take()
                .ok_or_else(|| TestError(String::from("map value before key")))?;
            self.entries.push((key, value.serialize(TestSerializer)?));
            Ok(())
        }
        fn end(self) -> SerResult {
            Ok(TestValue::Map(self.entries))
        }
    }

    #[derive(Default)]
    struct StructSerializer {
        fields: Vec<(String, TestValue)>,
    }

    impl SerializeStruct for StructSerializer {
        type Ok = TestValue;
        type Error = TestError;
        fn serialize_field<T: ?Sized + Serialize>(
            &mut self,
            key: &'static str,
            value: &T,
        ) -> Result<(), TestError> {
            self.fields
                .push((key.into(), value.serialize(TestSerializer)?));
            Ok(())
        }
        fn end(self) -> SerResult {
            Ok(TestValue::Map(self.fields))
        }
    }

    struct StructVariantSerializer {
        variant: &'static str,
        fields: Vec<(String, TestValue)>,
    }

    impl SerializeStructVariant for StructVariantSerializer {
        type Ok = TestValue;
        type Error = TestError;
        fn serialize_field<T: ?Sized + Serialize>(
            &mut self,
            key: &'static str,
            value: &T,
        ) -> Result<(), TestError> {
            self.fields
                .push((key.into(), value.serialize(TestSerializer)?));
            Ok(())
        }
        fn end(self) -> SerResult {
            Ok(TestValue::Map(vec![(
                self.variant.into(),
                TestValue::Map(self.fields),
            )]))
        }
    }

    impl<'de> Deserializer<'de> for TestValue {
        type Error = TestError;

        fn deserialize_any<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, TestError> {
            match self {
                TestValue::Unit => visitor.visit_unit(),
                TestValue::Bool(value) => visitor.visit_bool(value),
                TestValue::Int(value) => visitor.visit_i64(value),
                TestValue::UInt(value) => visitor.visit_u64(value),
                TestValue::Str(value) => visitor.visit_string(value),
                TestValue::Seq(items) => visitor.visit_seq(TestSeqAccess {
                    items: items.into_iter(),
                }),
                TestValue::Map(entries) => visitor.visit_map(TestMapAccess { entries, index: 0 }),
            }
        }

        fn deserialize_option<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, TestError> {
            match self {
                TestValue::Unit => visitor.visit_none(),
                other => visitor.visit_some(other),
            }
        }

        fn deserialize_enum<V: Visitor<'de>>(
            self,
            _name: &'static str,
            _variants: &'static [&'static str],
            visitor: V,
        ) -> Result<V::Value, TestError> {
            match self {
                TestValue::Str(variant) => visitor.visit_enum(TestEnumAccess {
                    variant,
                    content: None,
                }),
                TestValue::Map(mut entries) if entries.len() == 1 => {
                    let (variant, content) = entries.remove(0);
                    visitor.visit_enum(TestEnumAccess {
                        variant,
                        content: Some(content),
                    })
                }
                _ => Err(TestError(String::from("expected externally tagged enum"))),
            }
        }

        fn deserialize_struct<V: Visitor<'de>>(
            self,
            _name: &'static str,
            _fields: &'static [&'static str],
            visitor: V,
        ) -> Result<V::Value, TestError> {
            match self {
                TestValue::Map(entries) => visitor.visit_map(TestMapAccess { entries, index: 0 }),
                _ => Err(TestError(String::from("expected struct map"))),
            }
        }

        serde::forward_to_deserialize_any! {
            bool i8 i16 i32 i64 i128 u8 u16 u32 u64 u128 f32 f64 char str string
            bytes byte_buf unit unit_struct newtype_struct seq tuple tuple_struct map
            identifier ignored_any
        }
    }

    struct TestSeqAccess {
        items: alloc::vec::IntoIter<TestValue>,
    }

    impl<'de> de::SeqAccess<'de> for TestSeqAccess {
        type Error = TestError;
        fn next_element_seed<T: DeserializeSeed<'de>>(
            &mut self,
            seed: T,
        ) -> Result<Option<T::Value>, TestError> {
            match self.items.next() {
                Some(value) => seed.deserialize(value).map(Some),
                None => Ok(None),
            }
        }
    }

    struct TestMapAccess {
        entries: Vec<(String, TestValue)>,
        index: usize,
    }

    impl<'de> MapAccess<'de> for TestMapAccess {
        type Error = TestError;
        fn next_key_seed<K: DeserializeSeed<'de>>(
            &mut self,
            seed: K,
        ) -> Result<Option<K::Value>, TestError> {
            match self.entries.get(self.index) {
                Some((key, _)) => seed.deserialize(TestValue::Str(key.clone())).map(Some),
                None => Ok(None),
            }
        }
        fn next_value_seed<V: DeserializeSeed<'de>>(
            &mut self,
            seed: V,
        ) -> Result<V::Value, TestError> {
            match self.entries.get(self.index) {
                Some((_, value)) => {
                    let value = value.clone();
                    self.index += 1;
                    seed.deserialize(value)
                }
                None => Err(TestError(String::from("missing map value"))),
            }
        }
        fn size_hint(&self) -> Option<usize> {
            Some(self.entries.len().saturating_sub(self.index))
        }
    }

    struct TestEnumAccess {
        variant: String,
        content: Option<TestValue>,
    }

    impl<'de> EnumAccess<'de> for TestEnumAccess {
        type Error = TestError;
        type Variant = TestVariantAccess;
        fn variant_seed<V: DeserializeSeed<'de>>(
            self,
            seed: V,
        ) -> Result<(V::Value, Self::Variant), TestError> {
            let variant = seed.deserialize(TestValue::Str(self.variant))?;
            Ok((
                variant,
                TestVariantAccess {
                    content: self.content,
                },
            ))
        }
    }

    struct TestVariantAccess {
        content: Option<TestValue>,
    }

    impl<'de> VariantAccess<'de> for TestVariantAccess {
        type Error = TestError;
        fn unit_variant(self) -> Result<(), TestError> {
            match self.content {
                None => Ok(()),
                Some(_) => Err(TestError(String::from("expected unit variant"))),
            }
        }
        fn newtype_variant_seed<T: DeserializeSeed<'de>>(
            self,
            seed: T,
        ) -> Result<T::Value, TestError> {
            match self.content {
                Some(value) => seed.deserialize(value),
                None => Err(TestError(String::from("expected newtype variant"))),
            }
        }
        fn struct_variant<V: Visitor<'de>>(
            self,
            _fields: &'static [&'static str],
            visitor: V,
        ) -> Result<V::Value, TestError> {
            match self.content {
                Some(TestValue::Map(entries)) => {
                    visitor.visit_map(TestMapAccess { entries, index: 0 })
                }
                _ => Err(TestError(String::from("expected struct variant"))),
            }
        }
        fn tuple_variant<V: Visitor<'de>>(
            self,
            _len: usize,
            _visitor: V,
        ) -> Result<V::Value, TestError> {
            Err(TestError(String::from("tuple variants unsupported")))
        }
    }
}
