>原文链接： [Deferring Observable code until subscription in RxJava](http://blog.danlew.net/2015/07/23/deferring-observable-code-until-subscription-in-rxjava/)

>原文作者： Daniel Lew

>译文出自： [小鄧子的简书](http://www.jianshu.com/u/df40282480b4)

>译者： 小鄧子

![](https://raw.githubusercontent.com/prohan-git/AndroidNote/master/srcimage/rxjava_defer.png)

我越来越喜欢把RxJava的defer()操作符作为一个工具来使用，以确保Observable代码在被订阅后才执行（而不是创建后立即执行）

假设有个数据类：
```java
public class SomeType {  
private String value;

public void setValue(String value) {
  this.value = value;
}

public Observable<String> valueObservable() {
  return Observable.just(value);
}
}
```

这段代码在运行后会打印出什么呢？

```java
SomeType instance = new SomeType();  
Observable<String> value = instance.valueObservable();  
instance.setValue("Some Value");  
value.subscribe(System.out::println);
```

如果你认为会打印出“Some Value”，那就错了。而实际打印结果是“null”。因为在调用`Observable.just()`的时候，`value`已经初始化了。

`just()，from()`这类能够创建Observable的操作符在创建之初，就已经存储了对象的值，而不被订阅的时候。这种情况，显然不是预期表现，我想要的`valueObservable()`应该是无论什么时候请求，都能够表现为当前值。

###Do It Yourself

一个解决办法就是使用`Observable.create()`，因为它允许为每个订阅者精确控制事件的发送。

```java
public Observable<String> valueObservable() {
  return Observable.create(new Observable.OnSubscribe<String>() {
    @Override public void call(Subscriber<? super String> subscriber) {

      subscriber.onNext(value);
      subscriber.onCompleted();
    }
  });
}
```
现在，valueObservable()将在订阅的时候发送当前值（事件）。它除了在订阅的时候才获取value（而不是创建的时候）之外，看起来和Observable.just()所做的没什么两样。


