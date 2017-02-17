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
`valueObservable()`重做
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

###The Simple Way
```java
public Observable<String> valueObservable() {
  return Observable.defer(new Func0<Observable<String>>() {
    @Override public Observable<String> call() {
      return Observable.just(value);
    }
  });
}
```
我所做的就是用defer()操作符封装原始代码，正是我想要的。defer()中的代码直到被订阅才会执行。我们只需要在请求数据的时候调用Observable.just()就哦了。

我更喜欢这个解决方案的原因：

1. 比Observable.create()更简单，不再需要手动调用onCompleted()。

1. 使用内置操作符，这种方式（可能）更得到官方的肯定。

使用defer()操作符的唯一缺点就是，每次订阅都会创建一个新的Observable对象。create()操作符则为每一个订阅者都使用同一个函数，所以，后者效率更高。一如既往地，如果有必要可以亲测性能或者尝试优化。

###Going Deeper

上面代码仅仅是为讲解所用，但是，切换到实际生产中，我们需要用BehaviorSubject替换所有代码。让我们来看一些更复杂的东西。

假设需要一个方法，首先将数据写进磁盘，然后再作为结果返回。这是一种用defer()操作符的实现：
```java
public Observable<SomeType> createSomeType(final String value) {
  return Observable.defer(new Func0<Observable<SomeType>>() {
    @Override public Observable<SomeType> call() {

      SomeType someType = new SomeType();
      someType.setValue(value);

      try {
        db.writeToDisk(someType);
      } catch (IOException e) {
        return Observable.error(e);
      }

      return Observable.just(someType);
    }
  });
}
```
这个例子稍微复杂一些，将数据写进磁盘的同时如果抛出异常并捕获，则立即调用onError，基本的思路是相同的，那就是：在订阅发生之前，不希望执行任何代码。

其实，有很多方式可以解决上面的问题，虽然使用defer()操作符只是其中之一，但是，使用起来真的很方便。
