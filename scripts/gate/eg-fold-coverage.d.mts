type CoverageRow = { op_seq: number; row_type: string; payload: string };

export function checkFoldCoverage(
    flowRows: readonly CoverageRow[],
    blockFlow: readonly (CoverageRow & { block_id: string; flow_op_seq: number })[],
): { pass: boolean; bad: number; badIds: string[]; note: string };
