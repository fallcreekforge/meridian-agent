//! Detailed financial rows and lookup records returned by Steam.

use std::{
   cmp::Ordering,
   collections::{
      HashMap,
      HashSet,
      hash_map::Entry,
   },
   hash::Hash,
   str::FromStr,
};

use meridian_credential_store::SecretString;
use meridian_store::{
   SteamDiscount,
   SteamSale,
   SteamSalesDate,
};
use serde::{
   Deserialize,
   Deserializer,
   de::Error as _,
};

use super::{
   SteamClient,
   SteamClientError,
   SteamError,
   client::JsonObject,
};

/// Steam emits some integer fields as decimal strings. Parse directly into
/// the destination integer so large cursors and prices never pass through f64.
fn integer<'de, D, T>(deserializer: D) -> Result<T, D::Error>
where
   D: Deserializer<'de>,
   T: Deserialize<'de> + FromStr,
{
   #[derive(Deserialize)]
   #[serde(untagged)]
   enum Integer<T> {
      Number(T),
      Text(String),
   }

   match Integer::deserialize(deserializer)? {
      Integer::Number(value) => Ok(value),
      Integer::Text(value) => {
         value
            .parse()
            .map_err(|_| D::Error::custom("invalid integer"))
      },
   }
}

fn optional_integer<'de, D, T>(deserializer: D) -> Result<Option<T>, D::Error>
where
   D: Deserializer<'de>,
   T: Deserialize<'de> + FromStr,
{
   integer(deserializer).map(Some)
}

fn objects<'de, D, T>(deserializer: D) -> Result<Vec<T>, D::Error>
where
   D: Deserializer<'de>,
   T: Deserialize<'de>,
{
   Vec::<JsonObject<T>>::deserialize(deserializer)
      .map(|items| items.into_iter().map(|JsonObject(item)| item).collect())
}

fn present_results<'de, D>(deserializer: D) -> Result<Option<Vec<DetailedSalesResult>>, D::Error>
where
   D: Deserializer<'de>,
{
   objects(deserializer).map(Some)
}

#[derive(Default, Deserialize)]
pub struct DetailedSalesPage {
   #[serde(deserialize_with = "integer")]
   pub max_id:                 u64,
   #[serde(default, deserialize_with = "present_results")]
   pub results:                Option<Vec<DetailedSalesResult>>,
   #[serde(default, deserialize_with = "objects")]
   pub key_request_info:       Vec<KeyRequestInfo>,
   #[serde(default, deserialize_with = "objects")]
   pub package_info:           Vec<PackageInfo>,
   #[serde(default, deserialize_with = "objects")]
   pub app_info:               Vec<AppInfo>,
   #[serde(default, deserialize_with = "objects")]
   pub bundle_info:            Vec<BundleInfo>,
   #[serde(default, deserialize_with = "objects")]
   pub discount_info:          Vec<DiscountInfo>,
   #[serde(default, deserialize_with = "objects")]
   pub combined_discount_info: Vec<CombinedDiscountInfo>,
   #[serde(default, deserialize_with = "objects")]
   pub game_item_info:         Vec<GameItemInfo>,
   #[serde(default, deserialize_with = "objects")]
   pub country_info:           Vec<CountryInfo>,
   #[serde(default, deserialize_with = "objects")]
   pub partner_info:           Vec<PartnerInfo>,
}

#[derive(Deserialize)]
pub struct DetailedSalesResult {
   #[serde(deserialize_with = "integer")]
   pub partnerid:                     u32,
   pub date:                          String,
   pub line_item_type:                String,
   pub packageid:                     Option<u32>,
   pub bundleid:                      Option<u32>,
   pub appid:                         Option<u32>,
   pub game_item_id:                  Option<i32>,
   pub package_sale_type:             Option<String>,
   pub key_request_id:                Option<u32>,
   pub platform:                      Option<String>,
   pub country_code:                  Option<String>,
   #[serde(default, deserialize_with = "optional_integer")]
   pub base_price:                    Option<u64>,
   #[serde(default, deserialize_with = "optional_integer")]
   pub sale_price:                    Option<u64>,
   pub currency:                      Option<String>,
   pub combined_discount_id:          Option<u32>,
   pub total_discount_percentage:     Option<i32>,
   pub gross_units_sold:              Option<i32>,
   pub gross_units_returned:          Option<i32>,
   pub gross_sales_usd:               Option<String>,
   pub gross_returns_usd:             Option<String>,
   pub net_tax_usd:                   Option<String>,
   pub gross_units_activated:         Option<i32>,
   #[serde(
      default,
      alias = "viw_grant_partnerid",
      deserialize_with = "optional_integer"
   )]
   pub view_grant_partnerid:          Option<u32>,
   pub net_units_sold:                Option<i32>,
   pub net_sales_usd:                 Option<String>,
   pub avg_sale_price_usd:            Option<String>,
   pub primary_appid:                 Option<u32>,
   pub additional_revenue_share_tier: Option<i32>,
}

/// Valve's unique identifying fields for a detailed sales aggregate.
/// Each collector validates and scopes its own date.
#[derive(Eq, Hash, PartialEq)]
struct AggregateKey {
   partnerid:            u32,
   line_item_type:       String,
   packageid:            Option<u32>,
   bundleid:             Option<u32>,
   appid:                Option<u32>,
   game_item_id:         Option<i32>,
   package_sale_type:    Option<String>,
   key_request_id:       Option<u32>,
   platform:             Option<String>,
   country_code:         Option<String>,
   base_price:           Option<u64>,
   sale_price:           Option<u64>,
   currency:             Option<String>,
   combined_discount_id: Option<u32>,
}

impl From<&DetailedSalesResult> for AggregateKey {
   fn from(row: &DetailedSalesResult) -> Self {
      Self {
         partnerid:            row.partnerid,
         line_item_type:       row.line_item_type.clone(),
         packageid:            row.packageid,
         bundleid:             row.bundleid,
         appid:                row.appid,
         game_item_id:         row.game_item_id,
         package_sale_type:    row.package_sale_type.clone(),
         key_request_id:       row.key_request_id,
         platform:             row.platform.clone(),
         country_code:         row.country_code.clone(),
         base_price:           row.base_price,
         sale_price:           row.sale_price,
         currency:             row.currency.clone(),
         combined_discount_id: row.combined_discount_id,
      }
   }
}

#[derive(Deserialize, Eq, PartialEq)]
pub struct KeyRequestInfo {
   pub key_request_id:             u32,
   pub key_request_notes:          Option<String>,
   pub game_code_id:               Option<i32>,
   pub game_code_description:      Option<String>,
   pub territory_code_id:          Option<i32>,
   pub territory_code_description: Option<String>,
}

#[derive(Deserialize, Eq, PartialEq)]
pub struct PackageInfo {
   pub packageid:    u32,
   pub package_name: String,
}

#[derive(Deserialize, Eq, PartialEq)]
pub struct AppInfo {
   pub appid:    u32,
   pub app_name: String,
}

#[derive(Deserialize, Eq, PartialEq)]
pub struct BundleInfo {
   pub bundleid:    u32,
   pub bundle_name: String,
}

#[derive(Deserialize, Eq, PartialEq)]
pub struct DiscountInfo {
   pub discountid:           i32,
   pub discount_description: Option<String>,
   pub discount_group:       Option<String>,
   pub discount_percentage:  Option<i32>,
}

#[derive(Deserialize, Eq, PartialEq)]
pub struct CombinedDiscountInfo {
   pub combined_discount_id:      u32,
   pub combined_discount_name:    String,
   pub total_discount_percentage: i32,
   #[serde(default)]
   pub discount_ids:              Vec<i32>,
}

#[derive(Deserialize, Eq, PartialEq)]
pub struct GameItemInfo {
   pub appid:                 u32,
   pub game_item_id:          i32,
   pub game_item_description: String,
   pub game_item_category:    String,
}

#[derive(Deserialize, Eq, PartialEq)]
pub struct CountryInfo {
   pub country_code: String,
   pub country_name: String,
   pub region:       String,
}

#[derive(Deserialize, Eq, PartialEq)]
pub struct PartnerInfo {
   #[serde(deserialize_with = "integer")]
   pub partnerid:    u32,
   pub partner_name: String,
}

/// A complete date retains its identity even if every sale was deleted.
#[derive(Default)]
pub(super) struct DetailedSales {
   date:               String,
   results:            Vec<DetailedSalesResult>,
   key_requests:       HashMap<u32, KeyRequestInfo>,
   packages:           HashMap<u32, PackageInfo>,
   apps:               HashMap<u32, AppInfo>,
   bundles:            HashMap<u32, BundleInfo>,
   discounts:          HashMap<i32, DiscountInfo>,
   combined_discounts: HashMap<u32, CombinedDiscountInfo>,
   game_items:         HashMap<(u32, i32), GameItemInfo>,
   countries:          HashMap<String, CountryInfo>,
   partners:           HashMap<u32, PartnerInfo>,
}

impl DetailedSales {
   /// Resolve references only after every page for this date has arrived.
   pub(super) fn flatten(self) -> Result<SteamSalesDate, SteamError> {
      let date = storage_date(&self.date)?;
      let mut rows = Vec::with_capacity(self.results.len());
      for row in self.results {
         let item = row
            .appid
            .zip(row.game_item_id)
            .and_then(|key| self.game_items.get(&key));
         let request = row.key_request_id.and_then(|id| self.key_requests.get(&id));
         let country = row
            .country_code
            .as_ref()
            .and_then(|code| self.countries.get(code));
         let combined = row
            .combined_discount_id
            .and_then(|id| self.combined_discounts.get(&id));
         let percentage = combined.map(|info| info.total_discount_percentage);
         if let (Some(actual), Some(expected)) = (row.total_discount_percentage, percentage)
            && actual != expected
         {
            return Err(SteamError::ConflictingLookup);
         }
         let discounts = combined.map(|info| {
            info
               .discount_ids
               .iter()
               .map(|&discountid| {
                  let discount = self.discounts.get(&discountid);
                  SteamDiscount {
                     discountid,
                     discount_description: discount
                        .and_then(|entry| entry.discount_description.clone()),
                     discount_group: discount.and_then(|entry| entry.discount_group.clone()),
                     discount_percentage: discount.and_then(|entry| entry.discount_percentage),
                  }
               })
               .collect()
         });
         let sale = SteamSale {
            partnerid: row.partnerid,
            partner_name: self
               .partners
               .get(&row.partnerid)
               .map(|info| info.partner_name.clone()),
            line_item_type: row.line_item_type,
            package_id: row.packageid,
            package_name: row
               .packageid
               .and_then(|id| self.packages.get(&id))
               .map(|info| info.package_name.clone()),
            bundle_id: row.bundleid,
            bundle_name: row
               .bundleid
               .and_then(|id| self.bundles.get(&id))
               .map(|info| info.bundle_name.clone()),
            app_id: row.appid,
            app_name: row
               .appid
               .and_then(|id| self.apps.get(&id))
               .map(|info| info.app_name.clone()),
            game_item_id: row.game_item_id,
            game_item_description: item.map(|info| info.game_item_description.clone()),
            game_item_category: item.map(|info| info.game_item_category.clone()),
            package_sale_type: row.package_sale_type,
            key_request_id: row.key_request_id,
            key_request_notes: request.and_then(|info| info.key_request_notes.clone()),
            game_code_id: request.and_then(|info| info.game_code_id),
            game_code_description: request.and_then(|info| info.game_code_description.clone()),
            territory_code_id: request.and_then(|info| info.territory_code_id),
            territory_code_description: request
               .and_then(|info| info.territory_code_description.clone()),
            platform: row.platform,
            country_code: row.country_code,
            country_name: country.map(|info| info.country_name.clone()),
            region: country.map(|info| info.region.clone()),
            base_price: cents(row.base_price)?,
            sale_price: cents(row.sale_price)?,
            currency: row.currency,
            combined_discount_id: row.combined_discount_id,
            combined_discount_name: combined.map(|info| info.combined_discount_name.clone()),
            total_discount_percentage: row.total_discount_percentage.or(percentage),
            discounts,
            gross_units_sold: row.gross_units_sold,
            gross_units_returned: row.gross_units_returned,
            gross_sales_usd: row.gross_sales_usd,
            gross_returns_usd: row.gross_returns_usd,
            net_tax_usd: row.net_tax_usd,
            gross_units_activated: row.gross_units_activated,
            view_grant_partnerid: row.view_grant_partnerid,
            view_grant_partner_name: row
               .view_grant_partnerid
               .and_then(|id| self.partners.get(&id))
               .map(|info| info.partner_name.clone()),
            net_units_sold: row.net_units_sold,
            net_sales_usd: row.net_sales_usd,
            avg_sale_price_usd: row.avg_sale_price_usd,
            primary_appid: row.primary_appid,
            primary_app_name: row
               .primary_appid
               .and_then(|id| self.apps.get(&id))
               .map(|info| info.app_name.clone()),
            additional_revenue_share_tier: row.additional_revenue_share_tier,
         };
         if sale.application().is_none() {
            return Err(SteamError::MissingSalesApplication);
         }
         rows.push(sale);
      }
      Ok(SteamSalesDate { date, rows })
   }

   fn append(
      &mut self,
      page: DetailedSalesPage,
      seen: &mut HashSet<AggregateKey>,
   ) -> Result<(), SteamError> {
      if let Some(rows) = page.results {
         for row in &rows {
            if row.date != self.date {
               return Err(SteamClientError::InvalidResponse.into());
            }
            if !seen.insert(AggregateKey::from(row)) {
               return Err(SteamError::DuplicateSalesAggregate);
            }
         }
         self.results.extend(rows);
      }
      merge(&mut self.key_requests, page.key_request_info, |info| {
         info.key_request_id
      })?;
      merge(&mut self.packages, page.package_info, |info| info.packageid)?;
      merge(&mut self.apps, page.app_info, |info| info.appid)?;
      merge(&mut self.bundles, page.bundle_info, |info| info.bundleid)?;
      merge(&mut self.discounts, page.discount_info, |info| {
         info.discountid
      })?;
      merge(
         &mut self.combined_discounts,
         page.combined_discount_info,
         |info| info.combined_discount_id,
      )?;
      merge(&mut self.game_items, page.game_item_info, |info| {
         (info.appid, info.game_item_id)
      })?;
      merge(&mut self.countries, page.country_info, |info| {
         info.country_code.clone()
      })?;
      merge(&mut self.partners, page.partner_info, |info| info.partnerid)
   }
}

fn cents(value: Option<u64>) -> Result<Option<i64>, SteamClientError> {
   value
      .map(i64::try_from)
      .transpose()
      .map_err(|_| SteamClientError::InvalidResponse)
}

// Keep the Pacific calendar day unchanged across Steam's date spellings.
fn storage_date(date: &str) -> Result<String, SteamClientError> {
   if !date.is_ascii() {
      return Err(SteamClientError::InvalidResponse);
   }
   let (year, month, day) = match date.len() {
      8 => (&date[..4], &date[4..6], &date[6..]),
      10 if matches!(&date[4..5], "/" | "-") && date[4..5] == date[7..8] => {
         (&date[..4], &date[5..7], &date[8..])
      },
      _ => return Err(SteamClientError::InvalidResponse),
   };
   if ![year, month, day]
      .iter()
      .all(|part| part.bytes().all(|byte| byte.is_ascii_digit()))
   {
      return Err(SteamClientError::InvalidResponse);
   }
   Ok(format!("{year}-{month}-{day}"))
}

fn merge<K, V>(
   lookup: &mut HashMap<K, V>,
   records: Vec<V>,
   key: impl Fn(&V) -> K,
) -> Result<(), SteamError>
where
   K: Eq + Hash,
   V: Eq,
{
   for record in records {
      match lookup.entry(key(&record)) {
         Entry::Vacant(entry) => {
            entry.insert(record);
         },
         Entry::Occupied(entry) if entry.get() != &record => {
            return Err(SteamError::ConflictingLookup);
         },
         Entry::Occupied(_) => {},
      }
   }
   Ok(())
}

pub(super) async fn collect_detailed_sales(
   client: &dyn SteamClient,
   key: &SecretString,
   date: String,
) -> Result<DetailedSales, SteamError> {
   let mut sales = DetailedSales {
      date,
      ..DetailedSales::default()
   };
   let mut cursor = 0;
   let mut seen = HashSet::new();
   loop {
      let page = client.get_detailed_sales(key, &sales.date, cursor).await?;
      let next = page.max_id;
      match next.cmp(&cursor) {
         Ordering::Less => return Err(SteamError::CursorRegression),
         Ordering::Greater if page.results.is_none() => {
            return Err(SteamClientError::InvalidResponse.into());
         },
         Ordering::Equal => {
            sales.append(page, &mut seen)?;
            return Ok(sales);
         },
         Ordering::Greater => {
            sales.append(page, &mut seen)?;
            cursor = next;
         },
      }
   }
}

#[cfg(test)] mod tests;
