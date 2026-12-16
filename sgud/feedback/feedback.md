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
| 2026-12-16 | 自有套件 | 承接 2026-12-15 `w-converws`之七列(`port`為`0`、無關閉方法、無連線關閉事件、無`host`選項、`_mode`之`error`酬載、`can not send message`之原始錯誤物件)與`w-runqws`用戶端無關閉方法之列 | `w-converws` 1.0.118 已提供`port: 0`系統配發、`stop()`、`connChange(clientIds)`、`host`(預設`127.0.0.1`)、`error`事件為固定詞彙字串且無`_mode`,本套件已改接;用戶端之`close()`隨之可用.重連後不自動重訂主題仍存在. | `node_modules/w-converws/src/WConverwsServer.mjs`;`README.md`〈Breaking changes〉 |
| 2026-12-16 | 自有套件 | `w-convercr`、`w-converws`(用戶端) | 每條連線之請求名額(預設 64)於回覆確認後才釋放,同批到達之新請求可能早於釋放,故上層做併發限制須留約 2 倍餘裕(名額 32/33/40 配用戶端上限 32 仍有`'too many pending'`).建議:用戶端內建送出上限(依伺服端握手宣告之名額),或於文件說明此行為與餘裕取法.(實測版本 w-converws 1.0.118、w-convercr 1.0.2,升版時查得之最新版) | `src/WRunqwsClient.mjs`之`N_INFLIGHT`;`test/api-client.test.mjs`之`併發呼叫` |
| 2026-12-16 | 自有套件 | `w-convercr`(分片傳送) | 單筆超過約 2 MiB 之訊息分片傳送時,其後送出之小訊息可能先到(上行與推送皆然),上層要保序只能逐筆等回覆而使吞吐降為每往返一筆.建議提供保序送出選項,或於文件載明次序不保.(版本同上) | 本輪以兩筆(3 MiB 後接小筆)之往返實測;`README.md`〈呼叫之失敗與上限〉 |
| 2026-12-16 | 自有套件 | `wsemi`(`pmQueue`) | 每個任務執行前先`delay(1)`,名額未滿時亦延後送出;需要「名額內立即執行」時只能自用`queue`組.建議提供不延遲之選項或於 JSDoc 載明.(1.9.115) | `node_modules/wsemi/src/pmQueue.mjs` |
| 2026-12-16 | 全域技能 | `update-pks` | `compare-closure.mjs`只以套件進入點與專案之深層匯入展開閉包,經自有套件`src/`間接匯入之他套件函數(如`w-converws/src`所匯入之`w-websocket-client/src`與`wsemi/src`)不在閉包內,結果看似無變更;本輪須手動以`--entry`補 1 + 17 個入口才看到`WWebsocketClient.mjs`之整檔改寫.建議腳本沿自有套件被載入檔之裸匯入遞移展開. | `tmp`內之兩次比對輸出(結案時清除);事件:入口 1 個對 2 個、入口 8 個對 25 個之結果不同 |
| 2026-12-16 | 全域技能 | `role-coder-for-validate`(傳輸層升版) | 換傳輸層時,輸入空間軸應含「併發量超過新版上限」一格並以案釘住;本輪舊測試全套皆小量,改接後全綠,仍有 500 併發只成功 64 之語意改變,由壓測探針才發現. | `test/api-client.test.mjs`之`併發呼叫`;本輪探針結果 |
| 2026-12-16 | 自有套件 | `w-convercr`、`w-converws`(接收端組裝上限) | `'too many pending'`同時用於「請求在執行前被拒」與「回覆被用戶端組裝器拒收(該`func`已執行)」,呼叫端無法安全重試非冪等呼叫;接收端之組裝上限(`maxPendingPerConn`、`maxPendingBytesPerConn`)亦未於握手宣告,送端無法預先節流.建議兩類用不同代碼(或拒絕時帶「是否已執行」),或於握手宣告接收上限.(版本 w-converws 1.0.118、w-convercr 1.0.2) | `node_modules/w-convercr/src/sessionClient.mjs`之回覆片段拒收分支;`sessionServer.mjs`之請求名額拒收;`assembler.mjs`之上限判定 |
| 2026-12-16 | 全域技能 | `role-coder-for-validate`(承接上列「併發量超過新版上限」之列) | 僅補併發「數量」不足:本輪 500 併發小筆全數成功,大筆×併發(100 筆 3 MiB)才見接收端組裝上限拒收 2 筆而遺失.建議傳輸層升版之輸入空間軸列「單筆大小 × 併發數」之組合格,各以案釘住. | `test/api-deliver-isolation.test.mjs`之`too many pending`案;本輪探針結果 |
| 2026-12-16 | 全域技能 | `role-coder-for-test`(§10 變異驗證) | 手動變異或修前版以`mocha`跑時建議明寫加`--exit`(或設行程逾時):被變異拖到逾時之案未走到收尾,伺服器等資源未關而行程不結束;本輪占住測試鎖約10分鐘,手動終止後才放鎖.目前僅計時器參考檔附帶提及. | 本輪變異1:`api-client`兩案轉紅後行程懸置 |
| 2026-12-16 | 全域技能 | `role-writer-for-validate`(主張溯源) | 核實「某上限或錯誤詞彙由某端發生」類主張時,判定式在兩端共用模組者,須追到各端建構處是否傳入該參數.本輪一條外審意見經核實後仍把只屬伺服端之位元組合計上限寫成用戶端亦有. | `node_modules/w-convercr/src/sessionClient.mjs`建構組裝器未傳`maxPendingBytesTotal`;`readSessionOpt.mjs`僅伺服端讀該鍵 |
