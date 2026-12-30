use serde::{
   Deserialize,
   Serialize,
};
use uuid::Uuid;

use super::{
   AgentId,
   MessageId,
   Platform,
   PlatformGameId,
   StudioId,
};

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub enum ProtocolVersion {
   #[serde(rename = "1")]
   V1,
}

/// A game approved for synchronization.
///
/// This versioned allowlist remains separate from platform discovery records so
/// adding locally collected fields cannot expand the outbound payload.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct GameV1 {
   pub platform:         Platform,
   /// The game's identifier on the external platform.
   pub platform_game_id: PlatformGameId,
   pub name:             String,
}

/// An outbound envelope for public sync protocol version 1.
///
/// Changes to this type can expand the customer-to-cloud trust boundary and
/// require security review. Platform authentication material is deliberately
/// absent from this type system.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SyncEnvelopeV1 {
   pub protocol_version: ProtocolVersion,
   pub studio_id:        StudioId,
   pub agent_id:         AgentId,
   /// Keep this ID for every delivery attempt of the persisted envelope.
   pub message_id:       MessageId,
   pub batch_id:         Uuid,
   /// One-based position across the entire batch, including fragments.
   pub sequence:         u32,
   pub envelope_count:   u32,
   pub payload:          PayloadV1,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum PayloadV1 {
   SteamFinancials(SteamFinancialsV1),
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SteamFinancialsV1 {
   pub previous_highwatermark: u64,
   pub highwatermark:          u64,
   pub applications:           Vec<ApplicationFinancialsV1>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ApplicationFinancialsV1 {
   pub game:  GameV1,
   pub dates: Vec<DailyFinancialsV1>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct DailyFinancialsV1 {
   pub date:      String,
   pub operation: FinancialOperationV1,
}

/// Absence has no effect. A fragmented replacement takes effect only once
/// every part for the game and date and every batch envelope have arrived.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum FinancialOperationV1 {
   #[expect(
      clippy::empty_enum_variants_with_brackets,
      reason = "Serde checks unknown fields on a struct variant, unlike a tagged unit variant."
   )]
   Clear {},
   Replace {
      records: Vec<FinancialRecordV1>,
   },
   ReplaceFragment {
      fragment_number: u32,
      fragment_count:  u32,
      records:         Vec<FinancialRecordV1>,
   },
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct DiscountV1 {
   pub discountid:           i32,
   pub discount_description: Option<String>,
   pub discount_group:       Option<String>,
   pub discount_percentage:  Option<i32>,
}

/// Approved financial fields. Dollar amounts retain their decimal spelling.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct FinancialRecordV1 {
   pub partnerid:                     u32,
   pub partner_name:                  Option<String>,
   pub line_item_type:                String,
   pub package_id:                    Option<u32>,
   pub package_name:                  Option<String>,
   pub bundle_id:                     Option<u32>,
   pub bundle_name:                   Option<String>,
   pub app_id:                        Option<u32>,
   pub app_name:                      Option<String>,
   pub game_item_id:                  Option<u32>,
   pub game_item_description:         Option<String>,
   pub game_item_category:            Option<String>,
   pub package_sale_type:             Option<String>,
   pub key_request_id:                Option<u32>,
   pub game_code_id:                  Option<i32>,
   pub game_code_description:         Option<String>,
   pub territory_code_id:             Option<i32>,
   pub territory_code_description:    Option<String>,
   pub platform:                      Option<String>,
   pub country_code:                  Option<String>,
   pub country_name:                  Option<String>,
   pub region:                        Option<String>,
   pub base_price:                    Option<i64>,
   pub sale_price:                    Option<i64>,
   pub currency:                      Option<String>,
   pub combined_discount_id:          Option<u32>,
   pub combined_discount_name:        Option<String>,
   pub total_discount_percentage:     Option<i32>,
   pub discounts:                     Option<Vec<DiscountV1>>,
   pub gross_units_sold:              Option<i32>,
   pub gross_units_returned:          Option<i32>,
   pub gross_sales_usd:               Option<String>,
   pub gross_returns_usd:             Option<String>,
   pub net_tax_usd:                   Option<String>,
   pub gross_units_activated:         Option<i32>,
   pub view_grant_partnerid:          Option<u32>,
   pub view_grant_partner_name:       Option<String>,
   pub net_units_sold:                Option<i32>,
   pub net_sales_usd:                 Option<String>,
   pub avg_sale_price_usd:            Option<String>,
   pub primary_appid:                 Option<u32>,
   pub primary_app_name:              Option<String>,
   pub additional_revenue_share_tier: Option<i32>,
}

#[cfg(test)]
mod tests {
   use serde_json::{
      Value,
      json,
   };
   use uuid::Uuid;

   use super::{
      AgentId,
      ApplicationFinancialsV1,
      DailyFinancialsV1,
      FinancialOperationV1,
      GameV1,
      MessageId,
      PayloadV1,
      Platform,
      PlatformGameId,
      ProtocolVersion,
      SteamFinancialsV1,
      StudioId,
      SyncEnvelopeV1,
   };

   const AGENT_ID: &str = "8a7e2a12-91c6-47d1-bcde-02840eb58f98";
   const MESSAGE_ID: &str = "bea89f8a-881d-4d9a-8498-736b35c233f7";

   fn sample_envelope() -> SyncEnvelopeV1 {
      SyncEnvelopeV1 {
         protocol_version: ProtocolVersion::V1,
         studio_id:        StudioId::new("studio_test"),
         agent_id:         AgentId::from(Uuid::parse_str(AGENT_ID).unwrap()),
         message_id:       MessageId::from(Uuid::parse_str(MESSAGE_ID).unwrap()),
         batch_id:         Uuid::from_u128(7),
         sequence:         1,
         envelope_count:   1,
         payload:          PayloadV1::SteamFinancials(SteamFinancialsV1 {
            previous_highwatermark: 12,
            highwatermark:          u64::MAX,
            applications:           vec![ApplicationFinancialsV1 {
               game:  GameV1 {
                  platform:         Platform::Steam,
                  platform_game_id: PlatformGameId::new("42"),
                  name:             String::from("Test Game"),
               },
               dates: vec![DailyFinancialsV1 {
                  date:      "2026-01-01".into(),
                  operation: FinancialOperationV1::Clear {},
               }],
            }],
         }),
      }
   }

   #[test]
   fn envelope_round_trips_through_json() {
      let envelope = sample_envelope();
      let encoded = serde_json::to_string(&envelope).expect("sample envelope should serialize");
      let decoded = serde_json::from_str(&encoded).expect("sample envelope should deserialize");

      assert_eq!(envelope, decoded);
      assert_eq!(
         serde_json::from_str::<Value>(&encoded).expect("sample JSON should parse"),
         json!({
            "protocol_version": "1",
            "studio_id": "studio_test",
            "agent_id": AGENT_ID,
            "message_id": MESSAGE_ID,
            "batch_id": "00000000-0000-0000-0000-000000000007",
            "sequence": 1_u32, "envelope_count": 1_u32,
            "payload": {"steam_financials": {
               "previous_highwatermark": 12_u64, "highwatermark": u64::MAX,
               "applications": [{
                  "game": {"platform": "steam", "platform_game_id": "42", "name": "Test Game"},
                  "dates": [{"date":"2026-01-01","operation":{"type":"clear"}}]
               }]
            }}
         })
      );
   }

   #[test]
   fn envelope_requires_valid_uuid_identifiers() {
      for field in ["agent_id", "message_id", "batch_id"] {
         let mut encoded =
            serde_json::to_value(sample_envelope()).expect("sample should serialize");
         encoded[field] = json!("not-a-uuid");
         serde_json::from_value::<SyncEnvelopeV1>(encoded.clone())
            .expect_err("invalid UUID must be rejected");

         encoded
            .as_object_mut()
            .expect("sample is an object")
            .remove(field);
         serde_json::from_value::<SyncEnvelopeV1>(encoded)
            .expect_err("missing UUID must be rejected");
      }
   }

   #[test]
   fn envelope_rejects_credential_fields() {
      let mut encoded = serde_json::to_value(sample_envelope()).expect("sample should serialize");
      let Value::Object(ref mut fields) = encoded else {
         panic!("an envelope must serialize as an object");
      };
      fields.insert(String::from("credential"), json!("not-a-real-secret"));

      serde_json::from_value::<SyncEnvelopeV1>(encoded)
         .expect_err("credential fields must be rejected");
   }

   #[test]
   fn nested_objects_reject_unknown_fields() {
      let mut encoded = serde_json::to_value(sample_envelope()).unwrap();
      let payload = &mut encoded["payload"]["steam_financials"];
      for path in [
         "",
         "/applications/0",
         "/applications/0/game",
         "/applications/0/dates/0",
         "/applications/0/dates/0/operation",
      ] {
         let mut value = payload.clone();
         value.pointer_mut(path).unwrap()["credential"] = json!("synthetic");
         serde_json::from_value::<SteamFinancialsV1>(value).expect_err("unexpected field");
      }
   }

   #[test]
   fn unsupported_platform_is_rejected() {
      let mut encoded = serde_json::to_value(sample_envelope()).expect("sample should serialize");
      encoded["payload"]["steam_financials"]["applications"][0]["game"]["platform"] =
         json!("unimplemented");

      serde_json::from_value::<SyncEnvelopeV1>(encoded)
         .expect_err("unsupported platforms must be rejected");
   }
}
