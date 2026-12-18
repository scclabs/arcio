use arcio_common::ClusterSummary;
use arcio_fuse::ArcFs;
use arcio_s3::ColdCache;
use std::collections::HashMap;
use std::sync::atomic::Ordering;
use std::sync::Arc;

/// `(namespace, pvc_name, logical_limit, flash_limit, inode_limit)`
pub type VolumeLimitInfo = (String, String, i64, i64, i64);

/// Escape Prometheus exposition label values (`\`, `"`, `\n`).
pub fn escape_prom_label(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for ch in input.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '"' => out.push_str("\\\""),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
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
    let mut out = String::with_capacity(8192);
    out.push_str("# TYPE arcio_pvc_logical_bytes gauge\n");
    out.push_str("# TYPE arcio_pvc_flash_bytes gauge\n");
    out.push_str("# TYPE arcio_pvc_s3_bytes gauge\n");
    out.push_str("# TYPE arcio_pvc_trash_bytes gauge\n");
    out.push_str("# TYPE arcio_pvc_inodes_used gauge\n");
    out.push_str("# TYPE arcio_pvc_meta_ops_total counter\n");
    out.push_str("# TYPE arcio_pvc_data_bytes_total counter\n");
    out.push_str("# TYPE arcio_pvc_qos_throttled_seconds_total counter\n");
    out.push_str("# TYPE arcio_pvc_quota_limit gauge\n");

    for entry in summary.volumes.values() {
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
        out.push_str(&format!(
            "arcio_pvc_logical_bytes{{{}}} {}\n",
            lbl, entry.logical_used
        ));
        out.push_str(&format!(
            "arcio_pvc_flash_bytes{{{}}} {}\n",
            lbl, entry.flash_used
        ));
        out.push_str(&format!("arcio_pvc_s3_bytes{{{}}} {}\n", lbl, entry.s3_used));
        out.push_str(&format!(
            "arcio_pvc_trash_bytes{{{}}} {}\n",
            lbl, entry.trash_used
        ));
        out.push_str(&format!(
            "arcio_pvc_inodes_used{{{}}} {}\n",
            lbl, entry.inodes_used
        ));
        out.push_str(&format!(
            "arcio_pvc_meta_ops_total{{{}}} {}\n",
            lbl, entry.meta_ops
        ));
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
        if l_lim > 0 {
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
    for fs in mounts {
        let lbl = format!(
            "node=\"{}\",namespace=\"{}\",pvc=\"{}\",volume_id=\"{}\"",
            safe_node,
            escape_prom_label(&fs.vol_meta.namespace),
            escape_prom_label(&fs.vol_meta.pvc_name),
            escape_prom_label(&fs.vol_id)
        );
        out.push_str(&format!(
            "arcio_node_pvc_logical_bytes{{{}}} {}\n",
            lbl,
            fs.quota.logical_used()
        ));
        out.push_str(&format!(
            "arcio_node_pvc_flash_bytes{{{}}} {}\n",
            lbl,
            fs.quota.flash_used()
        ));
        out.push_str(&format!(
            "arcio_node_pvc_s3_bytes{{{}}} {}\n",
            lbl,
            fs.quota.s3_used()
        ));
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

    #[test]
    fn test_escape_prom_label_prevents_injection() {
        let raw = "vol\"}\narcio_fake_metric{x=\"1";
        let esc = escape_prom_label(raw);
        assert!(!esc.contains('\n'));
        assert!(esc.contains("\\\""));
        assert!(esc.contains("\\n"));
    }
}
