<script setup>
import { computed, onActivated, onMounted, reactive, ref, watch } from 'vue'
import { storeToRefs } from 'pinia'
import { ElMessage, ElMessageBox } from 'element-plus'
import {
  addVeilImageCdks,
  claimVeilImageNow,
  deleteVeilImageCdk,
  enableVeilImageCdk,
  getVeilImageStatus,
  pauseVeilImageCdk,
  resetVeilImageCdk,
  saveVeilImageConfig,
} from '@/api/veilimage'
import { fmtTime } from '@/api/request'
import { useStatsStore } from '@/stores/stats'
import { useRuntimeStore } from '@/stores/runtime'

const statsStore = useStatsStore()
const runtime = useRuntimeStore()
const { dataVersion } = storeToRefs(runtime)

const loading = ref(false)
const saving = ref(false)
const adding = ref(false)
const claiming = ref(false)

const form = reactive({
  enabled: false,
  mode: 'both',
  low_watermark: 100,
  claim_quantity: 200,
  identity_key: '',
  switch_mail_source: false,
})

const stateMeta = reactive({
  has_identity: false,
  identity_source: 'none',
  mail_source: 'outlook',
  auth_paused: false,
  cooldown_remaining_s: 0,
  last_error: '',
  last_claim_at: 0,
  last_claim_summary: null,
  available_icloud_relay: 0,
  in_flight: false,
  alerts: [],
  cdk_summary: { total: 0, active: 0, exhausted: 0, paused: 0, error: 0, known_remaining_balance: null },
})

const cdks = ref([])
const newKeysText = ref('')
const newKeysNote = ref('')
const manualQty = ref(200)
const lastManualResult = ref(null)

const STATUS_TAG = {
  active: { type: 'success', label: '可用' },
  exhausted: { type: 'info', label: '已耗尽' },
  paused: { type: 'warning', label: '已暂停' },
  error: { type: 'danger', label: '异常' },
}

const identityStatusText = computed(() => {
  if (stateMeta.identity_source === 'env') return '已从服务端加载'
  if (stateMeta.identity_source === 'db') return '已在后台覆盖'
  return '未配置'
})

const identityTagType = computed(() => (stateMeta.has_identity ? 'success' : 'warning'))

const identityPlaceholder = computed(() => {
  if (stateMeta.identity_source === 'env') return '已从服务端环境加载（留空保持不变，填写可覆盖）'
  if (stateMeta.identity_source === 'db') return '已在后台加密保存（留空保持不变，填写可覆盖）'
  return '若未加 IP 白名单，请填写 X-API-Identity 密钥（保存后永不回显）'
})

const newKeysCount = computed(
  () => newKeysText.value.split('\n').map((s) => s.trim()).filter((s) => s && !s.startsWith('#')).length,
)

function applySnapshot(res, { syncForm = true } = {}) {
  if (!res) return
  const cfg = res.config || {}
  if (syncForm) {
    form.enabled = !!cfg.enabled
    form.mode = cfg.mode || 'both'
    form.low_watermark = cfg.low_watermark ?? 100
    form.claim_quantity = cfg.claim_quantity ?? 200
    form.identity_key = ''
    form.switch_mail_source = cfg.mail_source !== 'icloud_relay' && !!cfg.enabled
    manualQty.value = cfg.claim_quantity ?? 200
  }
  stateMeta.has_identity = !!cfg.has_identity
  stateMeta.identity_source = cfg.identity_source || 'none'
  stateMeta.mail_source = cfg.mail_source || 'outlook'
  stateMeta.auth_paused = !!cfg.auth_paused
  stateMeta.cooldown_remaining_s = Number(res.cooldown_remaining_s || 0)
  stateMeta.last_error = cfg.last_error || ''
  stateMeta.last_claim_at = Number(cfg.last_claim_at || 0)
  stateMeta.last_claim_summary = cfg.last_claim_summary || null
  stateMeta.available_icloud_relay = Number(res.available_icloud_relay ?? 0)
  stateMeta.in_flight = !!res.in_flight
  stateMeta.alerts = Array.isArray(res.alerts) ? res.alerts : []
  stateMeta.cdk_summary = res.cdk_summary || stateMeta.cdk_summary
  cdks.value = Array.isArray(res.cdks) ? res.cdks : []
}

async function loadStatus({ syncForm = true } = {}) {
  loading.value = true
  try {
    const res = await getVeilImageStatus()
    applySnapshot(res, { syncForm })
  } catch (e) {
    ElMessage.error('加载 VeilImage CDK 状态失败: ' + e.message)
  } finally {
    loading.value = false
  }
}

async function saveConfig() {
  saving.value = true
  try {
    const payload = {
      enabled: !!form.enabled,
      mode: form.mode,
      low_watermark: Number(form.low_watermark ?? 100),
      claim_quantity: Number(form.claim_quantity ?? 200),
      switch_mail_source: !!(form.enabled && stateMeta.mail_source !== 'icloud_relay' && form.switch_mail_source),
    }
    const idVal = (form.identity_key || '').trim()
    if (idVal) {
      payload.identity_key = idVal
    }
    const res = await saveVeilImageConfig(payload)
    applySnapshot(res, { syncForm: true })
    ElMessage.success('VeilImage CDK 配置已保存')
  } catch (e) {
    ElMessage.error('保存配置失败: ' + e.message)
  } finally {
    saving.value = false
  }
}

async function switchMailToIcloudRelay() {
  saving.value = true
  try {
    const res = await saveVeilImageConfig({ switch_mail_source: true })
    applySnapshot(res, { syncForm: true })
    ElMessage.success('已切换全局邮箱来源为 icloud_relay')
  } catch (e) {
    ElMessage.error('切换失败: ' + e.message)
  } finally {
    saving.value = false
  }
}

async function clearIdentityOverride() {
  try {
    await ElMessageBox.confirm('清空后台保存的身份密钥覆盖？（若服务端已配置环境变量，将自动回退到环境变量）', '确认', { type: 'warning' })
  } catch {
    return
  }
  saving.value = true
  try {
    const res = await saveVeilImageConfig({ identity_key: '' })
    applySnapshot(res, { syncForm: false })
    ElMessage.success('已清除后台身份密钥覆盖')
  } catch (e) {
    ElMessage.error(e.message)
  } finally {
    saving.value = false
  }
}

async function addCdks() {
  if (!newKeysText.value.trim()) {
    ElMessage.warning('请先粘贴至少一张 CDK 卡密')
    return
  }
  adding.value = true
  try {
    const res = await addVeilImageCdks(newKeysText.value, newKeysNote.value)
    newKeysText.value = ''
    newKeysNote.value = ''
    applySnapshot(res, { syncForm: false })
    ElMessage.success(`已添加 ${res.added || 0} 张 CDK（跳过重复 ${res.skipped || 0} 张）`)
  } catch (e) {
    ElMessage.error('添加失败: ' + e.message)
  } finally {
    adding.value = false
  }
}

async function actCdk(fn, id, okText) {
  try {
    const res = await fn(id)
    applySnapshot(res, { syncForm: false })
    ElMessage.success(okText)
  } catch (e) {
    ElMessage.error(e.message)
  }
}

async function removeCdk(row) {
  try {
    await ElMessageBox.confirm(`确认删除 CDK ${row.key_masked}？`, '删除确认', { type: 'warning' })
  } catch {
    return
  }
  await actCdk(deleteVeilImageCdk, row.id, '已删除 CDK')
}

async function claimNow() {
  claiming.value = true
  lastManualResult.value = null
  try {
    const res = await claimVeilImageNow({
      quantity: Number(manualQty.value || form.claim_quantity || 200),
      mode: form.mode,
    })
    applySnapshot(res, { syncForm: false })
    const r = res.result || {}
    lastManualResult.value = r
    ElMessage.success(
      `提取成功：分配 ${r.allocated ?? 0} 条，新增入库 ${r.inserted ?? 0} 个邮箱，剩余余额 ${r.remaining_balance ?? '未知'}`,
    )
    statsStore.refresh()
    runtime.bumpData()
  } catch (e) {
    if (e.data && e.data.cdks) {
      applySnapshot(e.data, { syncForm: false })
    } else {
      await loadStatus({ syncForm: false })
    }
    ElMessage.error('提取失败: ' + e.message)
  } finally {
    claiming.value = false
  }
}

watch(dataVersion, () => {
  loadStatus({ syncForm: false })
})
onMounted(() => loadStatus({ syncForm: true }))
onActivated(() => loadStatus({ syncForm: false }))
</script>

<template>
  <el-card shadow="never" v-loading="loading" style="margin-bottom: 16px">
    <template #header>
      <div class="cdk-header">
        <div class="cdk-title-wrap">
          <span class="section-title" style="margin: 0">VeilImage CDK 自动补邮箱</span>
          <el-tag size="small" :type="stateMeta.available_icloud_relay < form.low_watermark ? 'warning' : 'success'" effect="light">
            iCloud 中转可用 {{ stateMeta.available_icloud_relay }}
          </el-tag>
          <el-tag size="small" :type="identityTagType" effect="plain">
            身份密钥：{{ identityStatusText }}
          </el-tag>
          <el-tag size="small" :type="stateMeta.mail_source === 'icloud_relay' ? 'success' : 'warning'" effect="plain">
            邮箱来源：{{ stateMeta.mail_source }}
          </el-tag>
        </div>
        <div style="display: flex; gap: 8px; align-items: center">
          <el-button
            v-if="stateMeta.mail_source !== 'icloud_relay'"
            size="small"
            type="warning"
            plain
            :loading="saving"
            @click="switchMailToIcloudRelay"
          >
            切为 icloud_relay
          </el-button>
          <el-button size="small" @click="loadStatus({ syncForm: false })">刷新</el-button>
        </div>
      </div>
    </template>

    <el-alert
      v-for="a in stateMeta.alerts"
      :key="a.code + a.message"
      :type="a.level === 'error' ? 'error' : 'warning'"
      :title="a.message"
      :closable="false"
      show-icon
      style="margin-bottom: 12px"
    />

    <el-form label-width="110px" size="small" class="cdk-form">
      <el-form-item label="自动补邮箱">
        <div style="display: flex; align-items: center; gap: 12px; flex-wrap: wrap">
          <el-switch v-model="form.enabled" />
          <span class="hint">开启后当 iCloud 中转可用数低于低水位且有可用 CDK 时，自动提取写入号池（单飞互斥防重复扣费）</span>
        </div>
      </el-form-item>

      <el-form-item label="提取模式">
        <el-radio-group v-model="form.mode">
          <el-radio value="both">原始 + 分裂双邮箱（推荐，扣 1 次返回 2 个）</el-radio>
          <el-radio value="original_only">仅原始邮箱（claim-original）</el-radio>
        </el-radio-group>
      </el-form-item>

      <el-form-item label="水位与数量">
        <el-space wrap :size="16">
          <span>
            低水位阈值
            <el-input-number v-model="form.low_watermark" :min="0" :max="50000" style="margin-left: 6px; width: 130px" />
          </span>
          <span>
            单次提取数
            <el-input-number v-model="form.claim_quantity" :min="1" :max="1000" style="margin-left: 6px; width: 130px" />
          </span>
          <el-checkbox v-if="form.enabled && stateMeta.mail_source !== 'icloud_relay'" v-model="form.switch_mail_source">
            保存时同步切换邮箱来源为 icloud_relay
          </el-checkbox>
        </el-space>
      </el-form-item>

      <el-form-item label="身份密钥">
        <div style="display: flex; gap: 8px; width: 100%; max-width: 620px; align-items: center">
          <el-input
            v-model="form.identity_key"
            type="password"
            show-password
            class="mono"
            :placeholder="identityPlaceholder"
            style="flex: 1"
          />
          <el-button
            v-if="stateMeta.identity_source === 'db'"
            size="small"
            plain
            @click="clearIdentityOverride"
          >
            清除覆盖
          </el-button>
        </div>
      </el-form-item>

      <el-form-item>
        <div style="display: flex; gap: 12px; align-items: center; flex-wrap: wrap">
          <el-button type="primary" :loading="saving" @click="saveConfig">保存配置</el-button>
          <el-divider direction="vertical" />
          <span class="hint">手动立即提取：</span>
          <el-input-number v-model="manualQty" :min="1" :max="1000" style="width: 120px" />
          <el-button type="success" plain :loading="claiming || stateMeta.in_flight" @click="claimNow">
            立即提取 {{ manualQty }} 条
          </el-button>
        </div>
        <div v-if="lastManualResult" class="hint" style="margin-top: 6px; color: var(--el-color-success)">
          本次已分配 {{ lastManualResult.allocated }} 条（模式 {{ lastManualResult.mode }}），新增入库 {{ lastManualResult.inserted }} / 更新 {{ lastManualResult.updated }} / 去重跳过 {{ lastManualResult.skipped }}，该卡剩余余额：{{ lastManualResult.remaining_balance ?? '未知' }}
        </div>
        <div v-else-if="stateMeta.last_claim_summary" class="hint" style="margin-top: 6px">
          最近提取（{{ fmtTime(stateMeta.last_claim_at) }} · {{ stateMeta.last_claim_summary.cdk_masked }}）：分配 {{ stateMeta.last_claim_summary.allocated }} 条，新增 {{ stateMeta.last_claim_summary.inserted }} 个邮箱，剩余余额 {{ stateMeta.last_claim_summary.remaining_balance ?? '未知' }}
        </div>
      </el-form-item>
    </el-form>

    <el-divider style="margin: 12px 0" />

    <div class="queue-section">
      <div style="display: flex; justify-content: space-between; align-items: center; margin-bottom: 8px; flex-wrap: wrap; gap: 8px">
        <span style="font-weight: 600; font-size: 13px">
          CDK 卡密队列（可用 {{ stateMeta.cdk_summary.active }} / 总计 {{ stateMeta.cdk_summary.total }}
          <template v-if="stateMeta.cdk_summary.known_remaining_balance !== null">
            · 已知剩余总额度 {{ stateMeta.cdk_summary.known_remaining_balance }}
          </template>）
        </span>
        <span class="hint">409 耗尽后自动切换队列下一张可用 CDK；界面仅显示脱敏前后缀</span>
      </div>

      <div style="display: flex; gap: 8px; margin-bottom: 10px; align-items: flex-start; flex-wrap: wrap">
        <el-input
          v-model="newKeysText"
          type="textarea"
          :rows="2"
          class="mono"
          placeholder="批量粘贴 CDK 卡密，每行一张（添加后立即脱敏保存，不回显明文）"
          style="flex: 1; min-width: 280px"
        />
        <div style="display: flex; flex-direction: column; gap: 6px; width: 200px">
          <el-input v-model="newKeysNote" size="small" placeholder="可选备注（如 批次1）" />
          <el-button type="primary" plain size="small" :loading="adding" @click="addCdks">
            添加到队列{{ newKeysCount ? ` (${newKeysCount})` : '' }}
          </el-button>
        </div>
      </div>

      <el-table :data="cdks" size="small" stripe style="width: 100%">
        <el-table-column prop="id" label="ID" width="54" />
        <el-table-column label="卡密（脱敏）" min-width="150">
          <template #default="{ row }">
            <span class="mono">{{ row.key_masked }}</span>
          </template>
        </el-table-column>
        <el-table-column prop="note" label="备注" min-width="100" show-overflow-tooltip />
        <el-table-column label="状态" width="90">
          <template #default="{ row }">
            <el-tag size="small" :type="STATUS_TAG[row.status]?.type || 'info'">
              {{ STATUS_TAG[row.status]?.label || row.status }}
            </el-tag>
          </template>
        </el-table-column>
        <el-table-column label="剩余余额" width="95">
          <template #default="{ row }">
            {{ row.remaining_balance === null || row.remaining_balance === undefined ? '未知' : row.remaining_balance }}
          </template>
        </el-table-column>
        <el-table-column label="累计已提" width="95">
          <template #default="{ row }">{{ row.total_claimed || 0 }}</template>
        </el-table-column>
        <el-table-column label="最近提取" width="155">
          <template #default="{ row }">{{ fmtTime(row.last_claimed_at) }}</template>
        </el-table-column>
        <el-table-column prop="last_error" label="最近状态/错误" min-width="180" show-overflow-tooltip />
        <el-table-column label="操作" width="170" fixed="right">
          <template #default="{ row }">
            <el-button
              v-if="row.status === 'active'"
              size="small"
              text
              type="warning"
              @click="actCdk(pauseVeilImageCdk, row.id, '已暂停该 CDK')"
            >
              暂停
            </el-button>
            <el-button
              v-else-if="row.status === 'paused'"
              size="small"
              text
              type="success"
              @click="actCdk(enableVeilImageCdk, row.id, '已启用该 CDK')"
            >
              启用
            </el-button>
            <el-button
              v-else
              size="small"
              text
              type="primary"
              @click="actCdk(resetVeilImageCdk, row.id, '已重置为可用')"
            >
              重置
            </el-button>
            <el-button size="small" text type="danger" @click="removeCdk(row)">删除</el-button>
          </template>
        </el-table-column>
        <template #empty>
          <el-empty description="队列暂无 CDK 卡密，请在上方批量粘贴添加" :image-size="56" />
        </template>
      </el-table>
    </div>
  </el-card>
</template>

<style scoped>
.cdk-header {
  display: flex;
  justify-content: space-between;
  align-items: center;
  gap: 8px;
  flex-wrap: wrap;
}
.cdk-title-wrap {
  display: flex;
  align-items: center;
  gap: 8px;
  flex-wrap: wrap;
}
.cdk-form :deep(.el-form-item) {
  margin-bottom: 10px;
}
</style>
