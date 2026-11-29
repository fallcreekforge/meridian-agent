-- Disable the enforcement of foreign-keys constraints
PRAGMA foreign_keys = off;
-- Create "new_mer_platform" table
CREATE TABLE `new_mer_platform` (`platform_id` integer NULL, `name` text NOT NULL, PRIMARY KEY (`platform_id`));
-- Copy rows from old table "mer_platform" to new temporary table "new_mer_platform"
INSERT INTO `new_mer_platform` (`platform_id`, `name`) SELECT `platform_id`, `name` FROM `mer_platform`;
-- Drop "mer_platform" table after copying rows
DROP TABLE `mer_platform`;
-- Rename temporary table "new_mer_platform" to "mer_platform"
ALTER TABLE `new_mer_platform` RENAME TO `mer_platform`;
-- Create index "mer_platform_name" to table: "mer_platform"
CREATE UNIQUE INDEX `mer_platform_name` ON `mer_platform` (`name`);
-- Create "new_mer_batch_process" table
CREATE TABLE `new_mer_batch_process` (`batch_process_id` integer NULL, `process_start` text NOT NULL, `process_end` text NULL, `batch_process_type_id` integer NOT NULL, `batch_process_status_id` integer NOT NULL, `platform_id` integer NOT NULL, PRIMARY KEY (`batch_process_id`), CONSTRAINT `0` FOREIGN KEY (`platform_id`) REFERENCES `mer_platform` (`platform_id`) ON UPDATE NO ACTION ON DELETE NO ACTION, CONSTRAINT `1` FOREIGN KEY (`batch_process_status_id`) REFERENCES `mer_batch_process_status` (`batch_process_status_id`) ON UPDATE NO ACTION ON DELETE NO ACTION, CONSTRAINT `2` FOREIGN KEY (`batch_process_type_id`) REFERENCES `mer_batch_process_type` (`batch_process_type_id`) ON UPDATE NO ACTION ON DELETE NO ACTION);
-- Copy rows from old table "mer_batch_process" to new temporary table "new_mer_batch_process"
INSERT INTO `new_mer_batch_process` (`batch_process_id`, `process_start`, `process_end`, `batch_process_type_id`, `batch_process_status_id`, `platform_id`) SELECT `batch_process_id`, `process_start`, `process_end`, `batch_process_type_id`, `batch_process_status_id`, `platform_id` FROM `mer_batch_process`;
-- Drop "mer_batch_process" table after copying rows
DROP TABLE `mer_batch_process`;
-- Rename temporary table "new_mer_batch_process" to "mer_batch_process"
ALTER TABLE `new_mer_batch_process` RENAME TO `mer_batch_process`;
-- Create "new_mer_batch_process_type" table
CREATE TABLE `new_mer_batch_process_type` (`batch_process_type_id` integer NULL, `name` text NOT NULL, PRIMARY KEY (`batch_process_type_id`));
-- Copy rows from old table "mer_batch_process_type" to new temporary table "new_mer_batch_process_type"
INSERT INTO `new_mer_batch_process_type` (`batch_process_type_id`, `name`) SELECT `batch_process_type_id`, `name` FROM `mer_batch_process_type`;
-- Drop "mer_batch_process_type" table after copying rows
DROP TABLE `mer_batch_process_type`;
-- Rename temporary table "new_mer_batch_process_type" to "mer_batch_process_type"
ALTER TABLE `new_mer_batch_process_type` RENAME TO `mer_batch_process_type`;
-- Create index "mer_batch_process_type_name" to table: "mer_batch_process_type"
CREATE UNIQUE INDEX `mer_batch_process_type_name` ON `mer_batch_process_type` (`name`);
-- Create "new_mer_batch_process_status" table
CREATE TABLE `new_mer_batch_process_status` (`batch_process_status_id` integer NULL, `name` text NOT NULL, PRIMARY KEY (`batch_process_status_id`));
-- Copy rows from old table "mer_batch_process_status" to new temporary table "new_mer_batch_process_status"
INSERT INTO `new_mer_batch_process_status` (`batch_process_status_id`, `name`) SELECT `batch_process_status_id`, `name` FROM `mer_batch_process_status`;
-- Drop "mer_batch_process_status" table after copying rows
DROP TABLE `mer_batch_process_status`;
-- Rename temporary table "new_mer_batch_process_status" to "mer_batch_process_status"
ALTER TABLE `new_mer_batch_process_status` RENAME TO `mer_batch_process_status`;
-- Create index "mer_batch_process_status_name" to table: "mer_batch_process_status"
CREATE UNIQUE INDEX `mer_batch_process_status_name` ON `mer_batch_process_status` (`name`);
-- Create index "steam_partner_highwatermark_batch_process_id" to table: "steam_partner_highwatermark"
CREATE UNIQUE INDEX `steam_partner_highwatermark_batch_process_id` ON `steam_partner_highwatermark` (`batch_process_id`);
-- Create "new_steam_detailed_sales_result" table
CREATE TABLE `new_steam_detailed_sales_result` (`detailed_sales_result_id` integer NULL, `application_id` integer NOT NULL, `batch_process_id` integer NOT NULL, `partnerid` integer NULL, `partner_name` text NULL, `date` text NOT NULL, `line_item_type` text NULL, `package_id` integer NULL, `package_name` text NULL, `bundle_id` integer NULL, `bundle_name` text NULL, `app_id` integer NULL, `app_name` text NULL, `game_item_id` integer NULL, `game_item_description` text NULL, `game_item_category` text NULL, `package_sale_type` text NULL, `key_request_id` integer NULL, `key_request_notes` text NULL, `game_code_id` integer NULL, `game_code_description` text NULL, `territory_code_id` integer NULL, `territory_code_description` text NULL, `platform` text NULL, `country_code` text NULL, `country_name` text NULL, `region` text NULL, `base_price` integer NULL, `sale_price` integer NULL, `currency` text NULL, `combined_discount_id` integer NULL, `combined_discount_name` text NULL, `total_discount_percentage` integer NULL, `discounts_json` text NULL, `gross_units_sold` integer NULL, `gross_units_returned` integer NULL, `gross_sales_usd` text NULL, `gross_returns_usd` text NULL, `net_tax_usd` text NULL, `gross_units_activated` integer NULL, `view_grant_partnerid` integer NULL, `view_grant_partner_name` text NULL, `net_units_sold` integer NULL, `net_sales_usd` text NULL, `avg_sale_price_usd` text NULL, `primary_appid` integer NULL, `primary_app_name` text NULL, `additional_revenue_share_tier` integer NULL, PRIMARY KEY (`detailed_sales_result_id`), CONSTRAINT `0` FOREIGN KEY (`batch_process_id`) REFERENCES `mer_batch_process` (`batch_process_id`) ON UPDATE NO ACTION ON DELETE NO ACTION, CONSTRAINT `1` FOREIGN KEY (`application_id`) REFERENCES `mer_application` (`application_id`) ON UPDATE NO ACTION ON DELETE NO ACTION, CHECK (
        discounts_json IS NULL
        OR (json_valid(discounts_json) AND json_type(discounts_json) = 'array')
    ));
-- Copy rows from old table "steam_detailed_sales_result" to new temporary table "new_steam_detailed_sales_result"
INSERT INTO `new_steam_detailed_sales_result` (`detailed_sales_result_id`, `application_id`, `batch_process_id`, `partnerid`, `partner_name`, `date`, `line_item_type`, `package_id`, `package_name`, `bundle_id`, `bundle_name`, `app_id`, `app_name`, `game_item_id`, `game_item_description`, `game_item_category`, `package_sale_type`, `key_request_id`, `key_request_notes`, `game_code_id`, `game_code_description`, `territory_code_id`, `territory_code_description`, `platform`, `country_code`, `country_name`, `region`, `base_price`, `sale_price`, `currency`, `combined_discount_id`, `combined_discount_name`, `total_discount_percentage`, `discounts_json`, `gross_units_sold`, `gross_units_returned`, `gross_sales_usd`, `gross_returns_usd`, `net_tax_usd`, `gross_units_activated`, `view_grant_partnerid`, `view_grant_partner_name`, `net_units_sold`, `net_sales_usd`, `avg_sale_price_usd`, `primary_appid`, `primary_app_name`, `additional_revenue_share_tier`) SELECT `detailed_sales_result_id`, `application_id`, `batch_process_id`, `partnerid`, `partner_name`, `date`, `line_item_type`, `package_id`, `package_name`, `bundle_id`, `bundle_name`, `app_id`, `app_name`, `game_item_id`, `game_item_description`, `game_item_category`, `package_sale_type`, `key_request_id`, `key_request_notes`, `game_code_id`, `game_code_description`, `territory_code_id`, `territory_code_description`, `platform`, `country_code`, `country_name`, `region`, `base_price`, `sale_price`, `currency`, `combined_discount_id`, `combined_discount_name`, `total_discount_percentage`, `discounts_json`, `gross_units_sold`, `gross_units_returned`, `gross_sales_usd`, `gross_returns_usd`, `net_tax_usd`, `gross_units_activated`, `view_grant_partnerid`, `view_grant_partner_name`, `net_units_sold`, `net_sales_usd`, `avg_sale_price_usd`, `primary_appid`, `primary_app_name`, `additional_revenue_share_tier` FROM `steam_detailed_sales_result`;
-- Drop "steam_detailed_sales_result" table after copying rows
DROP TABLE `steam_detailed_sales_result`;
-- Rename temporary table "new_steam_detailed_sales_result" to "steam_detailed_sales_result"
ALTER TABLE `new_steam_detailed_sales_result` RENAME TO `steam_detailed_sales_result`;
-- Enable back the enforcement of foreign-keys constraints
PRAGMA foreign_keys = on;

-- Bind this database to at most one registered agent.
CREATE TABLE mer_agent_registration (
    registration_id INTEGER PRIMARY KEY CHECK (registration_id = 1),
    studio_id       TEXT NOT NULL,
    agent_id        TEXT NOT NULL
);
