// How a research confidence value must be described.
//
// A bare number printed next to "置信度" reads as a probability. None of the
// values the product produces is calibrated:
//
//   DETERMINISTIC_FIXED_SCORE  three constants chosen with the bias rule in
//                              ReplayResearchEngine (0.78 / 0.72 / 0.58)
//   MODEL_DECLARED             the graph's own claim, never calibrated
//   ADAPTER_DEFAULT            the adapter's 0.50 because the graph gave none
//
// The source travels with the value so a reader can tell them apart, and an
// undeclared source says so instead of being silently treated as one of them.

export const CONFIDENCE_SOURCE_LABELS = {
  DETERMINISTIC_FIXED_SCORE: '本地确定性固定分数，非校准概率',
  MODEL_DECLARED: '模型自报，未经校准',
  ADAPTER_DEFAULT: '适配器默认值，模型未给出',
  UNSPECIFIED: '来源未标注',
};

export function describeConfidence(value, source) {
  if (value === undefined || value === null || value === '') return '未提供';
  const label = CONFIDENCE_SOURCE_LABELS[source] || CONFIDENCE_SOURCE_LABELS.UNSPECIFIED;
  return `${value}（${label}）`;
}
