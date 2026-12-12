window.WalsegQuarantineShelf = {
  name: "WalsegQuarantineShelf",
  props: { items: Array, volKey: String },
  emits: ["promoted"],
  data() { return { retryEpoch: {}, message: "" }; },
  methods: {
    fmtHex(row) {
      return window.WalsegFormat
        ? window.WalsegFormat.shortenHex(row.raw_hex, 12)
        : (row.raw_hex || "").slice(0, 24);
    },
    stateClass(row) {
      if (row.dispute_state === "promoted") return "tag-ok";
      if (row.error_code === "EPOCH_REWIND") return "tag-warn";
      return "tag-bad";
    },
    canPromote(row) {
      return row.error_code === "EPOCH_REWIND" && row.dispute_state === "pending";
    },
    async promote(row) {
      const epoch = Number(this.retryEpoch[row.id]);
      if (!Number.isInteger(epoch) || epoch < 0) { this.message = "重试纪元须为非负整数"; return; }
      this.message = "";
      const res = await fetch("/api/ingest/promote/" + row.id, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        credentials: "include",
        body: JSON.stringify({ retry_epoch: epoch }),
      });
      const data = await res.json();
      if (!data.ok) { this.message = data.message || "提升失败"; return; }
      this.message = "隔离 " + row.id + " 已派生成段 " + data.promotion.seg_no + " (E" + data.promotion.epoch + ")";
      this.$emit("promoted");
    },
  },
  template: `
  <section class="panel">
    <h2>隔离廊 · {{ volKey }}</h2>
    <p class="muted">畸形页不入正式段；倒拨时钟回绕段保留争议版本，核实新纪元后可派生新段。</p>
    <p v-if="message" class="muted">{{ message }}</p>
    <table v-if="items.length">
      <thead><tr><th>页序</th><th>错误码</th><th>争议态</th><th>时间</th><th>片段</th><th>处置</th></tr></thead>
      <tbody>
        <tr v-for="row in items" :key="row.id">
          <td>{{ row.page_index }}</td>
          <td :class="stateClass(row)">{{ row.error_code }}</td>
          <td>{{ row.dispute_state }}</td>
          <td>{{ row.created_at }}</td>
          <td><code>{{ fmtHex(row) }}</code></td>
          <td>
            <span v-if="row.dispute_state === 'promoted'" class="tag-ok">已派生 E{{ row.retry_epoch }}</span>
            <span v-else-if="canPromote(row)">
              <input v-model="retryEpoch[row.id]" placeholder="新纪元" style="width:90px"/>
              <button class="btn" @click="promote(row)">派生升格</button>
            </span>
            <span v-else class="muted">—</span>
          </td>
        </tr>
      </tbody>
    </table>
    <p v-else class="muted">当前卷暂无隔离行。</p>
  </section>`,
};
