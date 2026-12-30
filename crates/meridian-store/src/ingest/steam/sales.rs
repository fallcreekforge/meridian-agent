use serde::Serialize;

/// All rows for one Pacific calendar date in YYYY-MM-DD form.
pub struct SteamSalesDate {
   pub date: String,
   pub rows: Vec<SteamSale>,
}

/// A component can be referenced even when Steam omits its details.
#[derive(Serialize)]
pub struct SteamDiscount {
   pub discountid:           i32,
   #[serde(skip_serializing_if = "Option::is_none")]
   pub discount_description: Option<String>,
   #[serde(skip_serializing_if = "Option::is_none")]
   pub discount_group:       Option<String>,
   #[serde(skip_serializing_if = "Option::is_none")]
   pub discount_percentage:  Option<i32>,
}

/// Local sales projection. Dollar amounts retain Steam's decimal precision.
pub struct SteamSale {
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
   pub key_request_notes:             Option<String>,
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
   pub discounts:                     Option<Vec<SteamDiscount>>,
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

impl SteamSale {
   /// Steam associates package sales and key activations with the primary app.
   #[must_use]
   pub fn application(&self) -> Option<(u32, Option<&str>)> {
      let (id, name) = match self.line_item_type.as_str() {
         "MicroTxn" => (self.app_id, self.app_name.as_deref()),
         "Package" => (self.primary_appid, self.primary_app_name.as_deref()),
         _ => return None,
      };
      id.filter(|&value| value != 0).map(|value| (value, name))
   }
}
