"use client";

import { useRouter } from "next/navigation";

/**
 * 底部导航（对应旧静态页 js/footer.js 的 foot-bar 组件）：
 * 首页 → / ；中间 + → /blog/edit ；我的 → /info ；地图 / 消息在旧页里没有跳转，这里同样不跳。
 */
export default function FootBar({ activeBtn }: { activeBtn?: number }) {
  const router = useRouter();

  const toPage = (i: number) => {
    if (i === 0) router.push("/blog/edit");
    else if (i === 4) router.push("/info");
    else if (i === 1) router.push("/");
  };

  return (
    <div className="foot">
      <div className={`foot-box${activeBtn === 1 ? " active" : ""}`} onClick={() => toPage(1)}>
        <div className="foot-view">
          <i className="el-icon-s-home" />
        </div>
        <div className="foot-text">首页</div>
      </div>
      <div className={`foot-box${activeBtn === 2 ? " active" : ""}`} onClick={() => toPage(2)}>
        <div className="foot-view">
          <i className="el-icon-map-location" />
        </div>
        <div className="foot-text">地图</div>
      </div>
      <div className="foot-box" onClick={() => toPage(0)}>
        {/* eslint-disable-next-line @next/next/no-img-element */}
        <img className="add-btn" src="/imgs/add.png" alt="" />
      </div>
      <div className={`foot-box${activeBtn === 3 ? " active" : ""}`} onClick={() => toPage(3)}>
        <div className="foot-view">
          <i className="el-icon-chat-dot-round" />
        </div>
        <div className="foot-text">消息</div>
      </div>
      <div className={`foot-box${activeBtn === 4 ? " active" : ""}`} onClick={() => toPage(4)}>
        <div className="foot-view">
          <i className="el-icon-user" />
        </div>
        <div className="foot-text">我的</div>
      </div>
    </div>
  );
}
