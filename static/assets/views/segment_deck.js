window.WalsegSegmentDeck = {
  name: "WalsegSegmentDeck",
  props: { volumes: Array, segments: Array, selectedVol: String, settlement: Object },
  emits: ["select-vol"],
  computed: {
    surfaces() {
      return (this.settlement && this.settlement.surfaces) || {};
    },
    settled() {
      return this.settlement ? this.settlement.ok : null;
    },
  },
  methods: {
    surfaceOk(name) {
      const s = this.surfaces[name];
      return s ? s.ok : null;
    },
    highWater() {
      const s = this.surfaces["monotonic_time_window"];
      return s && s.epoch_high_water !== null ? "E" + s.epoch_high_water : "—";
    },
  },
  template: `
  <section class="panel">
    <h2>段卷与段文件</h2>
    <p class="muted">512 字节页为最小寻址单位；正式段与混收段分开展示。</p>
    <div class="form-row">
      <label>段卷
        <select :value="selectedVol" @change="$emit('select-vol', $event.target.value)">
          <option v-for="v in volumes" :key="v.vol_key" :value="v.vol_key">{{ v.vol_key }} · 分片 {{ v.shard_id }}</option>
        </select>
      </label>
    </div>
    <div class="fault-grid" style="margin-bottom:12px">
      <div class="fault-card">
        <strong>单调时间窗面</strong>
        <div :class="surfaceOk('monotonic_time_window') ? 'tag-ok' : 'tag-bad'">
          {{ surfaceOk('monotonic_time_window') ? '同源' : '假绿' }} · 高水位 {{ highWater() }}
        </div>
      </div>
      <div class="fault-card">
        <strong>正式段卷面</strong>
        <div :class="surfaceOk('formal_volume') ? 'tag-ok' : 'tag-bad'">
          {{ surfaceOk('formal_volume') ? '账实相符' : '账实不符' }}
        </div>
        <div class="muted" v-if="surfaces.formal_volume">
          used {{ surfaces.formal_volume.used_pages }} / formal {{ surfaces.formal_volume.formal_pages }}
        </div>
      </div>
      <div class="fault-card">
        <strong>段号前进标</strong>
        <div :class="surfaceOk('segment_forward_mark') ? 'tag-ok' : 'tag-bad'">
          {{ surfaceOk('segment_forward_mark') ? '单调前进' : '乱序/冒充' }}
        </div>
      </div>
    </div>
    <p v-if="settled !== null" :class="settled ? 'tag-ok' : 'tag-bad'">
      {{ settled ? '三面同源，已收口' : '存在假绿：回绕段未被三面一致收口，不报完工' }}
    </p>
    <table v-if="segments.length">
      <thead><tr><th>段号</th><th>epoch</th><th>页数</th><th>字节</th><th>状态</th><th>路径标签</th></tr></thead>
      <tbody>
        <tr v-for="s in segments" :key="s.seg_no">
          <td>{{ s.seg_no }}</td><td>{{ s.epoch }}</td><td>{{ s.page_count }}</td>
          <td>{{ s.byte_size }}</td><td>{{ s.formal_status }}</td><td>{{ s.path_label }}</td>
        </tr>
      </tbody>
    </table>
    <p v-else class="muted">该卷尚无段文件，请先投喂字节。</p>
    <p class="muted">页宽固定 512 字节；段号与 epoch 列仅反映最近元数据，不代表回放已完成。</p>
    <p class="muted">倒拨时钟回绕段不得冒充新段；三面读数同源自本面板起。</p>
  </section>`
};
