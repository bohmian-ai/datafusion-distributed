use datafusion::common::Result;
use datafusion::physical_expr::Partitioning;
use datafusion::physical_plan::PlanProperties;
use std::sync::Arc;

pub(super) fn scale_partitioning_props(
    props: &Arc<PlanProperties>,
    f: impl FnOnce(usize) -> usize,
) -> Result<Arc<PlanProperties>> {
    Ok(Arc::new(PlanProperties::new(
        props.eq_properties.clone(),
        scale_partitioning(&props.partitioning, f)?,
        props.emission_type,
        props.boundedness,
    )))
}

pub(super) fn scale_partitioning(
    partitioning: &Partitioning,
    f: impl FnOnce(usize) -> usize,
) -> Result<Partitioning> {
    match &partitioning {
        Partitioning::RoundRobinBatch(p) => Ok(Partitioning::RoundRobinBatch(f(*p))),
        Partitioning::Hash(hash, p) => Ok(Partitioning::Hash(hash.clone(), f(*p))),
        Partitioning::UnknownPartitioning(p) => Ok(Partitioning::UnknownPartitioning(f(*p))),
        // Coalescing concatenates every task's partitions, which keeps no valid range boundaries,
        // so a scaled range is only known by its partition count. DataFusion 56 plans
        // `preserve_file_partitions` scans as `Range`.
        Partitioning::Range(range) => {
            let count = range.partition_count();
            match f(count) {
                scaled if scaled == count => Ok(partitioning.clone()),
                scaled => Ok(Partitioning::UnknownPartitioning(scaled)),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::common::{ScalarValue, SplitPoint};
    use datafusion::physical_expr::{LexOrdering, PhysicalSortExpr, RangePartitioning};
    use datafusion::physical_plan::expressions::Column;

    fn range(split: i64) -> Partitioning {
        let ordering = LexOrdering::new([PhysicalSortExpr::new_default(Arc::new(Column::new(
            "key", 0,
        )))])
        .expect("non-empty ordering");
        Partitioning::Range(
            RangePartitioning::try_new(
                ordering,
                vec![SplitPoint::new(vec![ScalarValue::Int64(Some(split))])],
            )
            .expect("valid range partitioning"),
        )
    }

    #[test]
    fn scaled_range_becomes_unknown_with_scaled_count() {
        let scaled = scale_partitioning(&range(10), |p| p * 3).unwrap();
        assert!(matches!(scaled, Partitioning::UnknownPartitioning(6)));
    }

    #[test]
    fn unscaled_range_is_preserved() {
        let partitioning = range(10);
        let scaled = scale_partitioning(&partitioning, |p| p).unwrap();
        assert_eq!(scaled, partitioning);
    }
}
