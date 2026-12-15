# 回饋

本檔記錄任務結束時對自有套件、全域技能、全域設定之調整與抽提提案,一條一列,只增不改(處置結果另記一列並寫明承接哪一列).回饋是紀錄與提案,實際修改依通報管道辦理.

| 日期 | 類別 | 對象 | 內容 | 依據 |
| --- | --- | --- | --- | --- |
| 2026-12-15 | 自有套件 | `w-converws`(`WConverwsServer`) | `opt.port`為`0`時被視為未給而退為8080,無法由作業系統配發空閒埠;測試夾具須先自行取得空閒埠再傳入.建議以`undefined`／`null`判定未給,並於JSDoc說明.(以安裝版1.0.117實測,尚未對最新版核對,提報前須依通報規則先核對) | `test/tools/serverHarness.mjs`之`getFreePort` |
| 2026-12-15 | 自有套件 | `w-converws`(`WConverwsServer`) | 無關閉伺服器之公開方法,測試收尾只能取內部欄位(`ws._socket.server.close()`);建議提供`close()`並回傳完成之承諾.(安裝版1.0.117) | `test/tools/serverHarness.mjs`之`stop` |
| 2026-12-15 | 自有套件 | `w-converws`(`WConverwsServer`) | 無「單一連線關閉」事件;要依連線清理資源只能從`clientChange`(延後約1ms發出,連入時原地增項、關閉時以`filter`重建陣列)比對各連線之`sendData`.建議提供帶該連線識別之關閉事件.(安裝版1.0.117) | `src/WRunqwsServer.mjs`之`clientChange`監聽;`test/api-sub-registry.test.mjs`之合成事件案 |
| 2026-12-15 | 自有套件 | `w-converws`(`WConverwsServer`) | 綁定全部網路介面且無`host`選項,與預設不驗證身分(`opt.authenticate`未被呼叫)合併為暴露面;建議提供綁定位址選項.(安裝版1.0.117) | 同上之伺服端起動流程;本套件README〈何時用 / 不適用〉 |
| 2026-12-15 | 自有套件 | `w-runqws`(`WRunqwsClient`) | 用戶端無關閉方法(底層斷線後每秒自動重連),重連後不自動重訂主題;真實用戶端之測試只能放子行程並以`process.exit`收尾.建議提供`close()`與可選之自動重訂.本輪規定用戶端行為不變,故只記錄. | `test/tools/mongoFlowChild.mjs`;`README.md`〈用法〉之說明 |
| 2026-12-15 | 全域技能 | `role-handler-for-command-windows` | Git Bash下以`cmd /c "set X=v&& cmd"`傳環境變數給子行程時,字串被路徑轉換弄壞(錯誤訊息出現被截斷之指令名);建議該技能補一行:要設環境變數起子行程,改寫小包裝腳本(於腳本內設環境再起子行程).(若技能已載明則不採納) | 本輪嘗試以該寫法起`mocha`之錯誤輸出 |
| 2026-12-15 | 自有套件 | `w-converws`(`WConverwsServer`) | 收到可解析但不支援之`_mode`時,以整份輸入(含主題與任務內容)為`err`發出`error`事件(`msg:'can not find _mode in data'`),操作者依慣例記錄錯誤時會連同遠端酬載一起記;建議`err`只帶固定摘要(模式名稱不回顯亦可).(安裝版1.0.117,獨立審查亦指出,尚未對最新版核對,提報前須依通報規則先核對) | `node_modules/w-converws/src/WConverwsServer.mjs`之`_mode`分支;`sgud/state/state.md`〈已知缺口〉 |
| 2026-12-15 | 自有套件 | `w-converws`(`WConverwsServer`) | 經`ws.send`送出回呼回報之錯誤,以`msg:'can not send message'`連同原始錯誤物件發出`error`事件,錯誤物件是否含待送內容取決於底層;建議比照診斷輸出規格改為安全摘要.本套件之派送只能攔到同步拋錯,攔不到此路徑.(安裝版1.0.117) | `node_modules/w-converws/src/sendSplitData.mjs`之送出回呼;`test/api-deliver-isolation.test.mjs` |
| 2026-12-15 | 自有套件 | `w-runqws`(`test/api-mongo-flow.test.mjs`) | 全套第2次(共3次中之1次)曾出現該測試之子行程崩潰(輸出末行為`Node.js v24.22.1`,父行程解析JSON失敗);以重複6次與CPU加壓皆未重現,已加診斷輸出(失敗訊息帶子行程輸出尾段)、暖機與較長逾時,屬「已緩解、未證實根除」;下一輪全套若再現,以該診斷輸出之尾段為起點查. | `tmp`內已清除;證據見本輪報告〈全套〉 |
| 2026-12-15 | 全域技能 | `role-coder-for-test` | `mutcheck`之`--custom`(手寫變異之規格檔)對「命名空間隔離」「退訂全移除」「每個func之檢查」這類無法由行級變異算子產生之設計性缺陷很有用,建議技能於變異節補一則:行級變異全殺後,另以`--custom`補設計性變異.(若技能已載明則不採納) | 本輪`mutcheck`紀錄:行級100/108、補測後8/8、手寫9/9與2/2 |
| 2026-12-15 | 全域技能 | `role-coder-for-test` | 建議補一則:修前版對某些輸入(如主題為`execute`、`clientChange`)會無限遞迴或耗盡記憶體(`heap out of memory`),修前紅須逐檔、逐案以子行程跑並記錄離開碼,不可多檔同跑;報告把「崩潰」與「斷言失敗」分列.(技能之`references/pre-red-baseline.md`§6已有近似內容,若已涵蓋則不採納) | 本輪`tmp`內之逐檔修前紅腳本;修前紅摘要見報告 |
| 2026-12-15 | 全域技能 | `role-coder-for-test` | 建議補一則:以「每個請求恰回覆一次」為性質之測試,用戶端須計數重複回覆(原用戶端於收到第一份回覆即刪除待處理項,會吞掉第二份),否則把成功分支改成回呼兩次之變異會存活. | 獨立審查第9點;`test/tools/rawClient.mjs`之`dupReplies` |
| 2026-12-15 | 全域技能 | `role-coder-for-test` | 建議補一則:負向斷言之屏障若以「收到任一派送」計數,會被在途之另一筆派送提早放行;屏障應只計哨兵主題之派送. | 獨立審查第11點;`test/tools/serverHarness.mjs`之`flush` |
| 2026-12-15 | 全域技能 | `role-coder-for-test` | 建議補一則:要斷言「無效輸入未留下副作用」(未登記、未寫入)而對外行為看不出時,可於建構期間暫時以子類替換`globalThis.Map`取得內部登記表之參照(被測碼以`new Map()`建表者適用),斷言其鍵集合;須於`finally`還原. | `test/api-sub-registry-table.test.mjs` |
| 2026-12-15 | 全域技能 | `role-coder-for-test` | 建議補一則:負向斷言(「某連線沒有收到」)以同一有序連線上之哨兵訊息為屏障,等哨兵到達再斷言,不用`sleep`;並以覆寫已關閉連線之`readyState`與`send`計數來區分「登記殘留」與「無作為」.(若技能已載明則不採納) | `test/api-sub-registry.test.mjs`之`reviveAndCount`與`flush` |
