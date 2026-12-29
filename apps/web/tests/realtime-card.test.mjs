import './realtime-loader.mjs'
import assert from 'node:assert/strict'
import test from 'node:test'
import { createRenderer, h, nextTick, reactive } from 'vue'
const { default: Card } = await import('../app/components/features/console/OverviewRealtimeCard.vue')
const { default: Table } = await import('../app/components/features/console/OverviewRealtimeRankingTable.vue')
const { default: MetricTabsCard } = await import('../app/components/common/MetricTabsCard.vue')
const { organizationRealtimeView } = await import('../app/lib/realtime-ws.ts')

const element = (tag, text = '') => ({ tag, text, children: [], props: {} })
const renderer = createRenderer({
  createElement: tag => element(tag),
  createText: text => element('#text', text),
  createComment: () => element('#comment'),
  setElementText: (node, text) => { node.text = text },
  setText: (node, text) => { node.text = text },
  patchProp: (node, name, _, value) => { node.props[name] = value },
  parentNode: node => node.parent,
  nextSibling: node => node.parent.children[node.parent.children.indexOf(node) + 1],
  insert(node, parent, anchor) {
    node.parent = parent
    parent.children.splice(anchor ? parent.children.indexOf(anchor) : parent.children.length, 0, node)
  },
  remove(node) {
    node.parent.children.splice(node.parent.children.indexOf(node), 1)
  },
})
const flatten = node => [node, ...node.children.flatMap(flatten)]
const row = label => ({
  key: label, label, activeMinutes: 3, latestTokens: 12, medianTokens: 34, maxTokens: 56,
  latestCostUsd: 1, medianCostUsd: 2, maxCostUsd: 3,
})

test('switching a mounted personal project table to organization locks it to members', async () => {
  const root = element('root')
  const state = reactive({
    scope: 'personal', isLoading: false, isError: false,
    realtime: {
      points: [], totals: { totalTokens: 12, estimatedCostUsd: 1 },
      rankings: { devices: [row('Mac')], projects: [row('private-path')], members: [row('Alice')] },
    },
  })
  const app = renderer.createApp(() => h(Card, state))
  assert.deepEqual(Object.keys(organizationRealtimeView(state.realtime).rankings), ['members'])
  app.component('MetricTabsCard', MetricTabsCard)
  app.component('OverviewRealtimeRankingTable', Table)
  app.component('OverviewRealtimeBarPlot', () => null)
  app.component('MenuSelect', props => h('select', props))
  app.component('GoogleIcon', () => null)
  app.component('TabIndicator', () => null)
  app.mount(root)
  const nodes = tag => flatten(root).filter(node => node.tag === tag)
  const text = () => flatten(root).map(node => node.text).join(' ')
  const left = nodes('select')[0].props
  assert.deepEqual(left.options.map(o => o.label), ['按设备', '按项目'])
  left['onUpdate:modelValue']('project')
  await nextTick()
  assert.match(text(), /private-path/)
  state.scope = 'organization'
  await nextTick()
  assert.doesNotMatch(text(), /private-path|Mac/)
  assert.match(text(), /按成员.*Alice.*12/)
  assert.equal(nodes('select').length, 1)
  const sort = nodes('select')[0].props
  assert.deepEqual(sort.options.map(o => o.label), ['最新值', '中位数', '最大值'])
  left['onUpdate:modelValue']('project')
  sort['onUpdate:modelValue']('median')
  await nextTick()
  assert.match(text(), /Alice.*34/)
  sort['onUpdate:modelValue']('max')
  await nextTick()
  assert.match(text(), /Alice.*56/)
  nodes('button').filter(node => node.props.role === 'tab')[1].props.onClick()
  await nextTick()
  assert.match(text(), /Alice.*3\.00/)
  state.scope = 'personal'
  await nextTick()
  assert.match(text(), /Mac/)
  assert.doesNotMatch(text(), /private-path|Alice/)
  app.unmount()
})
