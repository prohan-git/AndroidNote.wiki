
# 1.什么是Rxjava
用可观测的序列来组成异步的，基于事件的库。
# 2.优点
简洁。
# 3.原理
有四个基本概念
#### 1.Observable(可被观察者)：发出事件
#### 2.Observer，Subscriber (观察者)：接受事件
#### 3.Subscribe（订阅）：连接
#### 4.事件
# 4.基本的使用
#### 1.创建观察者
```java
Observer<String> observer = new Observer<String>(){
    @Override
    public void onNext(String s) {
        Log.d(tag, "Item: " + s);
    }
    @Override
    public void onCompleted() {
        Log.d(tag, "Completed!");
    }

    @Override
    public void onError(Throwable e) {
        Log.d(tag, "Error!");
    }
    };
```
```java
Subscriber<String> subscriber = new Subscriber<String>() {
    @Override
    public void onNext(String s) {
        Log.d(tag, "Item: " + s);
    }

    @Override
    public void onCompleted() {
        Log.d(tag, "Completed!");
    }

    @Override
    public void onError(Throwable e) {
        Log.d(tag, "Error!");
    }
};
```
####2.创建被观察者
* `create`
```java
//OnSubscribe  参数相当于计划表
//当被订阅的时候 计划表中的计划`call`方法就会被调用
Observable observable = Observable.create(new Observable.OnSubscribe<String>() {
    @Override
    public void call(Subscriber<? super String> subscriber) {
        subscriber.onNext("Hello");
        subscriber.onNext("Hi");
        subscriber.onNext("Aloha");
        subscriber.onCompleted();
    }
});
```
* `just`
```java
Observable observable = Observable.just("Hello", "Hi", "Aloha");
// 将会依次调用：
// onNext("Hello");
// onNext("Hi");
// onNext("Aloha");
// onCompleted();
```
* `from(T[]) / from(Iterable<? extends T>)`
```java
String[] words = {"Hello", "Hi", "Aloha"};
Observable observable = Observable.from(words);
// 将会依次调用：
// onNext("Hello");
// onNext("Hi");
// onNext("Aloha");
// onCompleted();
```
####3.Subscribe (订阅,注册)
* 常规回调
```java
observable.subscribe(observer);
// 或者：
observable.subscribe(subscriber);
//此时调用OnSubscribe中的call
```
* 不完整定义的回调
```java
// 自动创建 Subscriber ，并使用 onNextAction 来定义 onNext()
observable.subscribe(onNextAction);
// 自动创建 Subscriber ，并使用 onNextAction 和 onErrorAction 来定义 onNext() 和 onError()
observable.subscribe(onNextAction, onErrorAction);
// 自动创建 Subscriber ，并使用 onNextAction、 onErrorAction 和 onCompletedAction 来定义 onNext()、 onError() 和 onCompleted()
observable.subscribe(onNextAction, onErrorAction, onCompletedAction);
```
# 5.异步，线程控制 —— Scheduler (一)
