Vue.component("footBar", {
  template: `
    <div class="foot">
    <div class="foot-box" :class="{active: activeBtn === 1}" @click="toPage(1)">
      <div class="foot-view"><i class="el-icon-s-home"></i></div>
      <div class="foot-text">首页</div>
    </div>
    <div class="foot-box" :class="{active: activeBtn === 2}" @click="toPage(2)">
      <div class="foot-view"><i class="el-icon-map-location"></i></div>
      <div class="foot-text">地图</div>
    </div>
    <div class="foot-box" @click="toPage(0)">
      <img class="add-btn" src="/imgs/add.png" alt="">
    </div>
    <div class="foot-box" style="position:relative" :class="{active: activeBtn === 3}" @click="toPage(3)">
      <div class="foot-view"><i class="el-icon-chat-dot-round"></i></div>
      <div class="foot-text">消息</div>
      <span v-if="unread>0" style="position:absolute;top:-4px;left:50%;margin-left:6px;min-width:16px;height:16px;line-height:16px;padding:0 4px;border-radius:8px;background:#ff6633;color:#fff;font-size:10px;text-align:center">{{unread > 99 ? '99+' : unread}}</span>
    </div>
    <div class="foot-box" :class="{active: activeBtn === 4}" @click="toPage(4)">
      <div class="foot-view"><i class="el-icon-user"></i></div>
      <div class="foot-text">我的</div>
    </div>
  </div>
  `,
  data() {
    return {
      unread: 0,
      unreadTimer: null
    }
  },
  props: ['activeBtn'],
  created() {
    this.refreshUnread();
    this.unreadTimer = setInterval(this.refreshUnread, 60000);
  },
  beforeDestroy() {
    if (this.unreadTimer) clearInterval(this.unreadTimer);
  },
  methods: {
    refreshUnread() {
      // 未登录时不要请求，否则会被 axios 拦截器跳去登录页
      const token = sessionStorage.getItem("token");
      if (!token) {
        this.unread = 0;
        return;
      }
      // 用 fetch 而不是 axios：token 过期时只清空角标，不触发全局 401 跳转，
      // 让公开页面（首页 / 店铺列表）上的游客继续浏览
      const base = (typeof util !== "undefined" && util.commonURL) || "/api";
      fetch(base + "/im/unread", {headers: {authorization: token}})
        .then(r => r.ok ? r.json() : null)
        .then(d => {
          if (d && d.success) this.unread = (d.data && d.data.total) || 0;
          else this.unread = 0;
        })
        .catch(() => {});
    },
    toPage(i) {
      if (i === 0) {
        location.href = "/blog-edit.html"
      } else if (i === 4) {
        location.href = "/info.html"
      } else if (i === 1){
        location.href = "/"
      } else if (i === 3){
        location.href = "/messages.html"
      }
    }
  }
})