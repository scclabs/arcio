use arcio_common::ClusterSummary;
use arcio_fuse::ArcFs;
use arcio_s3::ColdCache;
use std::collections::HashMap;
use std::sync::atomic::Ordering;
use std::sync::Arc;

/// `(namespace, pvc_name, logical_limit, flash_limit, inode_limit)`
pub type VolumeLimitInfo = (String, String, i64, i64, i64);

/// Escape Prometheus exposition label values (`\`, `"`, `\n`); strip `\r` and other control chars.
pub fn escape_prom_label(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for ch in input.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\n' => out.push_str("\\n"),
            c if c.is_control() => {}
            c => out.push(c),
        }
    }
    out
}

pub fn render_controller_metrics(
    summary: &ClusterSummary,
    limits: &HashMap<String, VolumeLimitInfo>,
) -> String {
    let mut entries: Vec<(&arcio_common::PvcSummaryEntry, String, i64, i64, i64)> = summary
        .volumes
        .values()
        .map(|entry| {
            let (ns, pvc, l_lim, f_lim, i_lim) = limits
                .get(&entry.vol_id)
                .cloned()
                .unwrap_or_else(|| ("unknown".into(), entry.vol_id.clone(), 0, 0, 0));
            let lbl = format!(
                "namespace=\"{}\",pvc=\"{}\",volume_id=\"{}\"",
                escape_prom_label(&ns),
                escape_prom_label(&pvc),
                escape_prom_label(&entry.vol_id)
            );
            (entry, lbl, l_lim, f_lim, i_lim)
        })
        .collect();
    entries.sort_by(|a, b| a.0.vol_id.cmp(&b.0.vol_id));

    let mut out = String::with_capacity(8192);

    out.push_str("# TYPE arcio_pvc_logical_bytes gauge\n");
    for (entry, lbl, _, _, _) in &entries {
        out.push_str(&format!(
            "arcio_pvc_logical_bytes{{{}}} {}\n",
            lbl, entry.logical_used
        ));
    }

    out.push_str("# TYPE arcio_pvc_flash_bytes gauge\n");
    for (entry, lbl, _, _, _) in &entries {
        out.push_str(&format!(
            "arcio_pvc_flash_bytes{{{}}} {}\n",
            lbl, entry.flash_used
        ));
    }

    out.push_str("# TYPE arcio_pvc_s3_bytes gauge\n");
    for (entry, lbl, _, _, _) in &entries {
        out.push_str(&format!("arcio_pvc_s3_bytes{{{}}} {}\n", lbl, entry.s3_used));
    }

    out.push_str("# TYPE arcio_pvc_trash_bytes gauge\n");
    for (entry, lbl, _, _, _) in &entries {
        out.push_str(&format!(
            "arcio_pvc_trash_bytes{{{}}} {}\n",
            lbl, entry.trash_used
        ));
    }

    out.push_str("# TYPE arcio_pvc_inodes_used gauge\n");
    for (entry, lbl, _, _, _) in &entries {
        out.push_str(&format!(
            "arcio_pvc_inodes_used{{{}}} {}\n",
            lbl, entry.inodes_used
        ));
    }

    out.push_str("# TYPE arcio_pvc_meta_ops_total counter\n");
    for (entry, lbl, _, _, _) in &entries {
        out.push_str(&format!(
            "arcio_pvc_meta_ops_total{{{}}} {}\n",
            lbl, entry.meta_ops
        ));
    }

    out.push_str("# TYPE arcio_pvc_data_bytes_total counter\n");
    for (entry, lbl, _, _, _) in &entries {
        out.push_str(&format!(
            "arcio_pvc_data_bytes_total{{{},rw=\"read\",tier=\"flash\"}} {}\n",
            lbl, entry.read_flash_bytes
        ));
        out.push_str(&format!(
            "arcio_pvc_data_bytes_total{{{},rw=\"read\",tier=\"ram_pack\"}} {}\n",
            lbl, entry.read_ram_bytes
        ));
        out.push_str(&format!(
            "arcio_pvc_data_bytes_total{{{},rw=\"read\",tier=\"nvme_l2\"}} {}\n",
            lbl, entry.read_nvme_bytes
        ));
        out.push_str(&format!(
            "arcio_pvc_data_bytes_total{{{},rw=\"read\",tier=\"s3\"}} {}\n",
            lbl, entry.read_s3_bytes
        ));
        out.push_str(&format!(
            "arcio_pvc_data_bytes_total{{{},rw=\"write\",tier=\"flash\"}} {}\n",
            lbl, entry.write_bytes
        ));
    }

    out.push_str("# TYPE arcio_pvc_qos_throttled_seconds_total counter\n");
    for (entry, lbl, _, _, _) in &entries {
        out.push_str(&format!(
            "arcio_pvc_qos_throttled_seconds_total{{{},type=\"meta\"}} {:.6}\n",
            lbl,
            (entry.throttled_meta_us as f64) / 1_000_000.0
        ));
        out.push_str(&format!(
            "arcio_pvc_qos_throttled_seconds_total{{{},type=\"data\"}} {:.6}\n",
            lbl,
            (entry.throttled_data_us as f64) / 1_000_000.0
        ));
    }

    out.push_str("# TYPE arcio_pvc_quota_limit gauge\n");
    for (_, lbl, l_lim, f_lim, i_lim) in &entries {
        if *l_lim > 0 {
            out.push_str(&format!(
                "arcio_pvc_quota_limit{{{},kind=\"logical\"}} {}\n",
                lbl, l_lim
            ));
            out.push_str(&format!(
                "arcio_pvc_quota_limit{{{},kind=\"flash\"}} {}\n",
                lbl, f_lim
            ));
            out.push_str(&format!(
                "arcio_pvc_quota_limit{{{},kind=\"inodes\"}} {}\n",
                lbl, i_lim
            ));
        }
    }

    out
}

pub fn render_node_metrics(node_name: &str, cache: &ColdCache, mounts: &[Arc<ArcFs>]) -> String {
    let mut out = String::with_capacity(4096);
    let safe_node = escape_prom_label(node_name);
    out.push_str("# TYPE arcio_node_ram_pack_cache_bytes gauge\n");
    out.push_str(&format!(
        "arcio_node_ram_pack_cache_bytes{{node=\"{}\"}} {}\n",
        safe_node,
        cache.ram_used_bytes()
    ));
    out.push_str("# TYPE arcio_node_nvme_l2_cache_bytes gauge\n");
    out.push_str(&format!(
        "arcio_node_nvme_l2_cache_bytes{{node=\"{}\"}} {}\n",
        safe_node,
        cache.nvme_used_bytes()
    ));
    out.push_str("# TYPE arcio_node_mounted_volumes gauge\n");
    out.push_str(&format!(
        "arcio_node_mounted_volumes{{node=\"{}\"}} {}\n",
        safe_node,
        mounts.len()
    ));

    let mut rows: Vec<(&Arc<ArcFs>, String)> = mounts
        .iter()
        .map(|fs| {
            let lbl = format!(
                "node=\"{}\",namespace=\"{}\",pvc=\"{}\",volume_id=\"{}\"",
                safe_node,
                escape_prom_label(&fs.vol_meta.namespace),
                escape_prom_label(&fs.vol_meta.pvc_name),
                escape_prom_label(&fs.vol_id)
            );
            (fs, lbl)
        })
        .collect();
    rows.sort_by(|a, b| a.0.vol_id.cmp(&b.0.vol_id));

    out.push_str("# TYPE arcio_node_pvc_logical_bytes gauge\n");
    for (fs, lbl) in &rows {
        out.push_str(&format!(
            "arcio_node_pvc_logical_bytes{{{}}} {}\n",
            lbl,
            fs.quota.logical_used()
        ));
    }

    out.push_str("# TYPE arcio_node_pvc_flash_bytes gauge\n");
    for (fs, lbl) in &rows {
        out.push_str(&format!(
            "arcio_node_pvc_flash_bytes{{{}}} {}\n",
            lbl,
            fs.quota.flash_used()
        ));
    }

    out.push_str("# TYPE arcio_node_pvc_s3_bytes gauge\n");
    for (fs, lbl) in &rows {
        out.push_str(&format!(
            "arcio_node_pvc_s3_bytes{{{}}} {}\n",
            lbl,
            fs.quota.s3_used()
        ));
    }

    out.push_str("# TYPE arcio_node_pvc_meta_ops_total counter\n");
    for (fs, lbl) in &rows {
        out.push_str(&format!(
            "arcio_node_pvc_meta_ops_total{{{}}} {}\n",
            lbl,
            fs.metrics.meta_ops.load(Ordering::Relaxed)
        ));
    }

    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use arcio_common::PvcSummaryEntry;
    use std::collections::HashSet;

    #[test]
    fn test_escape_prom_label_prevents_injection_and_strips_cr() {
        let raw = "vol\"}\r\narcio_fake_metric{x=\"1";
        let esc = escape_prom_label(raw);
        assert!(!esc.contains('\n'));
        assert!(!esc.contains('\r'));
        assert!(!esc.contains("\\r"));
        assert!(esc.contains("\\\""));
        assert!(esc.contains("\\n"));
    }

    #[test]
    fn test_render_controller_metrics_groups_families_contiguously() {
        let mut summary = ClusterSummary::default();
        for id in ["vol-b", "vol-a"] {
            summary.volumes.insert(
                id.to_string(),
                PvcSummaryEntry {
                    vol_id: id.to_string(),
                    logical_used: 100,
                    flash_used: 80,
                    s3_used: 20,
                    ..Default::default()
                },
            );
        }
        let mut limits = HashMap::new();
        limits.insert(
            "vol-a".to_string(),
            ("ns".into(), "pvc-a".into(), 1000, 500, 100),
        );
        limits.insert(
            "vol-b".to_string(),
            ("ns".into(), "pvc-b".into(), 2000, 1000, 200),
        );

        let body = render_controller_metrics(&summary, &limits);
        let mut seen_closed: HashSet<String> = HashSet::new();
        let mut current_family: Option<String> = None;
        for line in body.lines() {
            if let Some(rest) = line.strip_prefix("# TYPE ") {
                let fam = rest.split_whitespace().next().unwrap().to_string();
                assert!(
                    !seen_closed.contains(&fam),
                    "duplicate/reopened metric family {}",
                    fam
                );
                if let Some(prev) = current_family.replace(fam) {
                    seen_closed.insert(prev);
                }
            } else if !line.is_empty() && !line.starts_with('#') {
                let metric = line.split('{').next().unwrap();
                assert_eq!(
                    current_family.as_deref(),
                    Some(metric),
                    "sample {} emitted outside its # TYPE block {:?}",
                    metric,
                    current_family
                );
            }
        }
    }
}
