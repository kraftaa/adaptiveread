use std::collections::BTreeMap;
use std::fs;

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
struct Key {
    network: String,
    fixture: String,
    query: String,
    threshold: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct Plan {
    metadata_requests: u64,
    range_requests: u64,
    range_transferred: u64,
}

#[derive(Default)]
struct Samples {
    elapsed: Vec<f64>,
    plan: Option<Plan>,
    stable_plan: bool,
    overread_ratio: f64,
}

fn percentile(sorted: &[f64], percentile: f64) -> f64 {
    let index = ((sorted.len() - 1) as f64 * percentile).round() as usize;
    sorted[index]
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let path = std::env::args()
        .nth(1)
        .ok_or("usage: summarize <datafusion.csv>")?;
    let input = fs::read_to_string(path)?;
    let mut lines = input.lines();
    let header = lines.next().ok_or("CSV is empty")?;
    let expected = "network,fixture,query,threshold_bytes,trial,elapsed_ms,get_ranges_calls,metadata_requests,range_requests,metadata_transferred_bytes,logical_range_bytes,range_transferred_bytes,range_overread_ratio,peak_outstanding_response_bytes,peak_active_requests";
    if header != expected {
        return Err("unexpected CSV schema; rerun datafusion_screen".into());
    }

    let mut groups = BTreeMap::<Key, Samples>::new();
    for (line_number, line) in lines.enumerate() {
        let fields: Vec<_> = line.split(',').collect();
        if fields.len() != 15 {
            return Err(format!("invalid column count on line {}", line_number + 2).into());
        }
        let key = Key {
            network: fields[0].into(),
            fixture: fields[1].into(),
            query: fields[2].into(),
            threshold: fields[3].parse()?,
        };
        let plan = Plan {
            metadata_requests: fields[7].parse()?,
            range_requests: fields[8].parse()?,
            range_transferred: fields[11].parse()?,
        };
        let samples = groups.entry(key).or_insert_with(|| Samples {
            stable_plan: true,
            ..Default::default()
        });
        if let Some(existing) = &samples.plan {
            samples.stable_plan &= existing == &plan;
        } else {
            samples.plan = Some(plan);
        }
        samples.elapsed.push(fields[5].parse()?);
        samples.overread_ratio = fields[12].parse()?;
    }

    let defaults: BTreeMap<_, _> = groups
        .iter()
        .filter(|(key, _)| key.threshold == 1024 * 1024)
        .filter_map(|(key, samples)| {
            samples.plan.clone().map(|plan| {
                (
                    (key.network.clone(), key.fixture.clone(), key.query.clone()),
                    plan,
                )
            })
        })
        .collect();

    println!(
        "network,fixture,query,threshold_bytes,samples,median_ms,p10_ms,p90_ms,mean_ms,metadata_requests,range_requests,range_transferred_bytes,overread_ratio,stable_plan,same_plan_as_1m"
    );
    for (key, mut samples) in groups {
        samples.elapsed.sort_by(f64::total_cmp);
        let mean = samples.elapsed.iter().sum::<f64>() / samples.elapsed.len() as f64;
        let plan = samples.plan.ok_or("missing request plan")?;
        let condition = (key.network.clone(), key.fixture.clone(), key.query.clone());
        let same_as_default = defaults.get(&condition) == Some(&plan);
        println!(
            "{},{},{},{},{},{:.3},{:.3},{:.3},{:.3},{},{},{},{:.4},{},{}",
            key.network,
            key.fixture,
            key.query,
            key.threshold,
            samples.elapsed.len(),
            percentile(&samples.elapsed, 0.5),
            percentile(&samples.elapsed, 0.1),
            percentile(&samples.elapsed, 0.9),
            mean,
            plan.metadata_requests,
            plan.range_requests,
            plan.range_transferred,
            samples.overread_ratio,
            samples.stable_plan,
            same_as_default,
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn percentile_uses_nearest_rank_index() {
        let values = [1.0, 2.0, 3.0, 4.0, 5.0];
        assert_eq!(percentile(&values, 0.1), 1.0);
        assert_eq!(percentile(&values, 0.5), 3.0);
        assert_eq!(percentile(&values, 0.9), 5.0);
    }
}
