##转换操作符，过滤操作符
###Observable的转换操作符
####buffer操作符

buffer操作符周期性地收集源Observable产生的结果到列表中，并把这个列表提交给订阅者，订阅者处理后，清空buffer列表，同时接收下一次收集的结果并提交给订阅者，周而复始。

需要注意的是，一旦源Observable在产生结果的过程中出现异常，即使buffer已经存在收集到的结果，订阅者也会马上收到这个异常，并结束整个过程。
![](https://raw.githubusercontent.com/prohan-git/AndroidNote/master/srcimage/rxjava_range.png)