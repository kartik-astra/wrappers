use crate::stats;
use futures::executor;
use gcp_bigquery_client::{
    Client,
    client_builder::ClientBuilder,
    model::{
        get_query_results_parameters::GetQueryResultsParameters, job_reference::JobReference,
        query_request::QueryRequest, query_response::ResultSet,
        table_data_insert_all_request::TableDataInsertAllRequest,
    },
};
use pgrx::prelude::{AnyNumeric, Date, PgSqlErrorCode, Timestamp};
use pgrx::{JsonB, pg_sys};
use serde_json::json;
use std::collections::HashMap;
use std::str::FromStr;

use crate::setup_rustls_default_crypto_provider;
use supabase_wrappers::prelude::*;
use hashicorp_vault::{Vault, VaultClient, VaultError};
use std::env;

#[wrappers_fdw(
    version = "0.1.6",
    author = "Supabase",
    website = "https://github.com/supabase/wrappers/tree/main/wrappers/src/fdw/bigquery_fdw",
    error_type = "BigQueryFdwError"
)]
pub(crate) struct BigQueryFdw {
    rt: Runtime,
    client: Option<Client>,
    project_id: String,
    dataset_id: String,
    table: String,
    rowid_col: String,
    tgt_cols: Vec<Column>,
    job_ref: Option<JobReference>,
    page_token: Option<String>,
    scan_result: Option<ResultSet>,
    auth_mock: Option<GoogleAuthMock>,
}

impl BigQueryFdw {
    const FDW_NAME: &'static str = "BigQueryFdw";

    fn deparse(
        &self,
        quals: &[Qual],
        columns: &[Column],
        sorts: &[Sort],
        limit: &Option<Limit>,
    ) -> String {
        let tgts = if columns.is_empty() {
            "*".to_string()
        } else {
            columns
                .iter()
                .map(|c| c.name.clone())
                .collect::<Vec<String>>()
                .join(", ")
        };
        let table = if self.table.starts_with('(') {
            self.table.clone()
        } else {
            format!("`{}.{}.{}`", self.project_id, self.dataset_id, self.table,)
        };

        let mut sql = if quals.is_empty() {
            format!("select {tgts} from {table}")
        } else {
            let cond = quals
                .iter()
                .map(|q| q.deparse())
                .collect::<Vec<String>>()
                .join(" and ");
            format!("select {tgts} from {table} where {cond}")
        };

        // push down sorts
        if !sorts.is_empty() {
            let order_by = sorts
                .iter()
                .map(|sort| sort.deparse())
                .collect::<Vec<String>>()
                .join(", ");
            sql.push_str(&format!(" order by {order_by}"));
        }

        // push down limits
        // Note: Postgres will take limit and offset locally after reading rows
        // from remote, so we calculate the real limit and only use it without
        // pushing down offset.
        if let Some(limit) = limit {
            let real_limit = limit.offset + limit.count;
            sql.push_str(&format!(" limit {real_limit}"));
        }

        sql
    }

    // read one source row from result set and convert it to Postgres row
    fn extract_row(
        tgt_cols: &[Column],
        row: &mut Row,
        rs: &mut ResultSet,
    ) -> BigQueryFdwResult<bool> {
        if !rs.next_row() {
            return Ok(false);
        }

        // convert BigQuery field to Cell
        for tgt_col in tgt_cols {
            let cell = match tgt_col.type_oid {
                pg_sys::BOOLOID => rs.get_bool_by_name(&tgt_col.name)?.map(Cell::Bool),
                pg_sys::CHAROID => rs.get_i64_by_name(&tgt_col.name)?.map(|v| Cell::I8(v as _)),
                pg_sys::INT2OID => rs
                    .get_i64_by_name(&tgt_col.name)?
                    .map(|v| Cell::I16(v as _)),
                pg_sys::INT4OID => rs
                    .get_i64_by_name(&tgt_col.name)?
                    .map(|v| Cell::I32(v as _)),
                pg_sys::INT8OID => rs.get_i64_by_name(&tgt_col.name)?.map(Cell::I64),
                pg_sys::FLOAT4OID => rs
                    .get_f64_by_name(&tgt_col.name)?
                    .map(|v| Cell::F32(v as _)),
                pg_sys::FLOAT8OID => rs.get_f64_by_name(&tgt_col.name)?.map(Cell::F64),
                pg_sys