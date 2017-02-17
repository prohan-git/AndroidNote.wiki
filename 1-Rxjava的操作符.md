##操作符分类
#### 1. **`Creating Observables`**(*Observable的创建操作符*)
`Observable.create()、Observable.just()、Observable.from()`等等；
#### 2. **`Transforming Observables`**(*Observable的转换操作符*)

`observable.map()、observable.flatMap()、observable.buffer()`等等；
#### 3. **`Filtering Observables`**(*Observable的过滤操作符*)

`observable.filter()、observable.sample()、observable.take()`等等；
#### 4. **`Combining Observables`**(*Observable的组合操作符*)

`observable.join()、observable.merge()、observable.combineLatest()`等等；
#### 5. **`Error Handling Operators`**(*Observable的错误处理操作符*)
`observable.onErrorResumeNext()、observable.retry()`等等；
#### 6. **`Observable Utility Operators`**(*Observable的功能性操作符*)

`observable.subscribeOn()、observable.observeOn()、observable.delay()`等等；
#### 7. **`Conditional and Boolean Operators`**(*Observable的条件操作符*)

`observable.amb()、observable.contains()、observable.skipUntil()`等等；
#### 8. **`Mathematical and Aggregate Operators`**(*Observable数学运算及聚合操作符*)

`observable.count()、observable.reduce()、observable.concat()`等等；
#### 9. 其他如**`observable.toList()、observable.connect()、observable.publish()`**等等；

##创建型操作符
create操作符是所有创建型操作符的“根”，也就是说其他创建型操作符最后都是通过create操作符来创建Observable的，其流程图例如下：
![](https://raw.githubusercontent.com/prohan-git/AndroidNote/master/srcimage/rxjava_creat.png)
```java
Observable.create(new Observable.OnSubscribe<Integer>() {
    @Override
    public void call(Subscriber<? super Integer> observer) {
        try {
            if (!observer.isUnsubscribed()) {
                for (int i = 1; i < 5; i++) {
                    observer.onNext(i);
                }
                observer.onCompleted();
            }
        } catch (Exception e) {
            observer.onError(e);
        }
    }
 } ).subscribe(new Subscriber<Integer>() {
        @Override
        public void onNext(Integer item) {
            System.out.println("Next: " + item);
        }

        @Override
        public void onError(Throwable error) {
            System.err.println("Error: " + error.getMessage());
        }

        @Override
        public void onCompleted() {
            System.out.println("Sequence complete.");
        }
    });
```
运行结果如下： 
Next: 1 
Next: 2 
Next: 3 
Next: 4 
Sequence complete.

在使用create操作符时，最好要在回调的call函数中增加isUnsubscribed的判断，以便在subscriber在取消订阅时不会再执行call函数中相关代码逻辑，从而避免导致一些意想不到的错误出现；

##from操作符
From操作符是把其他类型的对象和数据类型转化成Observable，参数为数组，iteratorable等，其流程图例如下
![](https://raw.githubusercontent.com/prohan-git/AndroidNote/master/srcimage/rxjava_from.png)
```java
Integer[] items = { 0, 1, 2, 3, 4, 5 };
Observable myObservable = Observable.from(items);

myObservable.subscribe(
    new Action1<Integer>() {
        @Override
        public void call(Integer item) {
            System.out.println(item);
        }
    },
    new Action1<Throwable>() {
        @Override
        public void call(Throwable error) {
            System.out.println("Error encountered: " + error.getMessage());
        }
    },
    new Action0() {
        @Override
        public void call() {
            System.out.println("Sequence complete");
        }
    }
);
```
0 
1 
2 
3 
4 
5 
Sequence complete
###just操作符
just操作符也是把其他类型的对象和数据类型转化成Observable，它和from操作符很像，只是方法的参数有所差别，其流程图例如下： 
![](https://raw.githubusercontent.com/prohan-git/AndroidNote/master/srcimage/rxjava_just.png)
```just
Observable.just(1, 2, 3)
          .subscribe(new Subscriber<Integer>() {
        @Override
        public void onNext(Integer item) {
            System.out.println("Next: " + item);
        }

        @Override
        public void onError(Throwable error) {
            System.err.println("Error: " + error.getMessage());
        }

        @Override
        public void onCompleted() {
            System.out.println("Sequence complete.");
        }
    });
```
运行结果如下： 
Next: 1 
Next: 2 
Next: 3 
Sequence complete.

###defer操作符
[使用defer实现延时订阅](https://github.com/prohan-git/AndroidNote/wiki/Rxjava_defer()-%E5%BB%B6%E6%97%B6%E8%AE%A2%E9%98%85)


defer操作符是直到有订阅者订阅时，才通过Observable的工厂方法创建Observable并执行，defer操作符能够保证Observable的状态是最新的，其流程实例如下： 
![](https://raw.githubusercontent.com/prohan-git/AndroidNote/master/srcimage/rxjava_defer.png)
```java
        i=10;
        Observable justObservable = Observable.just(i);
        i=12;
        Observable deferObservable = Observable.defer(new Func0<Observable<Object>>() {
            @Override
            public Observable<Object> call() {
                return Observable.just(i);
            }
        });
        i=15;

        justObservable.subscribe(new Subscriber() {
            @Override
            public void onCompleted() {

            }

            @Override
            public void onError(Throwable e) {

            }

            @Override
            public void onNext(Object o) {
                System.out.println("just result:" + o.toString());
            }
        });

        deferObservable.subscribe(new Subscriber() {
            @Override
            public void onCompleted() {

            }

            @Override
            public void onError(Throwable e) {

            }

            @Override
            public void onNext(Object o) {
                System.out.println("defer result:" + o.toString());
            }
        });
   }
```
其中i是类的成员变量，运行结果如下： 
just result:10 
defer result:15

可以看到，just操作符是在创建Observable就进行了赋值操作，而defer是在订阅者订阅时才创建Observable，此时才进行真正的赋值操作。

###timer操作符
timer操作符是创建一串连续的数字，产生这些数字的时间间隔是一定的；这里有两种情况：
* 一种是隔一段时间产生一个数字，然后就结束，可以理解为延迟产生数字，其流程实例如下： 
![](https://raw.githubusercontent.com/prohan-git/AndroidNote/master/srcimage/rxjava_timer.png)
* 一种是每隔一段时间就产生一个数字，没有结束符，也就是是可以产生无限个连续的数字，其流程实例如下： 
![](https://raw.githubusercontent.com/prohan-git/AndroidNote/master/srcimage/rxjava_interval.png)
timer操作符默认情况下是运行在一个新线程上的，当然你可以通过传入参数来修改其运行的线程。 

```java
        //每隔两秒产生一个数字
        Observable.timer(2, 2, TimeUnit.SECONDS).subscribe(new Subscriber<Long>() {
            @Override
            public void onCompleted() {
                System.out.println("Sequence complete.");
            }

            @Override
            public void onError(Throwable e) {
                System.out.println("error:" + e.getMessage());
            }

            @Override
            public void onNext(Long aLong) {
                System.out.println("Next:" + aLong.toString());
            }
        });
```
###range操作符
range操作符是创建一组在从n开始，个数为m的连续数字，比如range(3,10)，就是创建3、4、5…12的一组数字，其流程实例如下
![](https://raw.githubusercontent.com/prohan-git/AndroidNote/master/srcimage/rxjava_range.png)

```java
//产生从3开始，个数为10个的连续数字
        Observable.range(3,10).subscribe(new Subscriber<Integer>() {
            @Override
            public void onCompleted() {
                System.out.println("Sequence complete.");
            }

            @Override
            public void onError(Throwable e) {
                System.out.println("error:" + e.getMessage());
            }

            @Override
            public void onNext(Integer i) {
                System.out.println("Next:" + i.toString());
            }
        });
````
运行结果如下： 
Next:3 
Next:4 
Next:5 
Next:6 
…. 
Next:12 
Sequence complete.
```java
        //前者: 间隔一段时间让range发出一个事件 
        Observable.zip(  
                Observable.interval(1, TimeUnit.SECONDS),  
                Observable.range(0, 10), (aLong, integer) -> integer)  
                .subscribe(System.out::println);  
  
        //后者: 延迟一段时间执行range  
        Observable.timer(2, TimeUnit.SECONDS)  
                .flatMap(aLong -> Observable.range(0, 10))  
                .subscribe(System.out::println);  
```
###repeat/repeatWhen操作符
repeat操作符是对某一个Observable，重复产生多次结果，其流程实例如下
![](https://raw.githubusercontent.com/prohan-git/AndroidNote/master/srcimage/rxjava_repeat.png)

repeatWhen操作符是对某一个Observable，有条件地重新订阅从而产生多次结果，其流程实例如下： 
![](https://raw.githubusercontent.com/prohan-git/AndroidNote/master/srcimage/rxjava_repeatwhen.png)

repeat和repeatWhen操作符默认情况下是运行在一个新线程上的，当然你可以通过传入参数来修改其运行的线程

repeat调用例子如下：
```java
//连续产生两组(3,4,5)的数字
        Observable.range(3,3).repeat(2).subscribe(new Subscriber<Integer>() {
            @Override
            public void onCompleted() {
                System.out.println("Sequence complete.");
            }

            @Override
            public void onError(Throwable e) {
                System.out.println("error:" + e.getMessage());
            }

            @Override
            public void onNext(Integer i) {
                System.out.println("Next:" + i.toString());
            }
        });
```
运行结果如下： 
Next:3

Next:4 

Next:5 

Next:3 

Next:4 

Next:5 

Sequence complete.


repeatWhen调用例子如下：

```java
Observable.just(1,2,3).repeatWhen(new Func1<Observable<? extends Void>, Observable<?>>() {
            @Override
            public Observable<?> call(Observable<? extends Void> observable) {
                //重复3次
                return observable.zipWith(Observable.range(1, 3), new Func2<Void, Integer, Integer>() {
                    @Override
                    public Integer call(Void aVoid, Integer integer) {
                        return integer;
                    }
                }).flatMap(new Func1<Integer, Observable<?>>() {
                    @Override
                    public Observable<?> call(Integer integer) {
                        System.out.println("delay repeat the " + integer + " count");
                        //1秒钟重复一次
                        return Observable.timer(1, TimeUnit.SECONDS);
                    }
                });
            }
        }).subscribe(new Subscriber<Integer>() {
            @Override
            public void onCompleted() {
                System.out.println("Sequence complete.");
            }

            @Override
            public void onError(Throwable e) {
                System.err.println("Error: " + e.getMessage());
            }

            @Override
            public void onNext(Integer value) {
                System.out.println("Next:" + value);
            }
        });
```
运行结果如下： 

Next:1 

Next:2 

Next:3 

repeat the 1 count 

Next:1 

Next:2 

Next:3 

repeat the 2 count 

Next:1 

Next:2 

Next:3 

repeat the 3 count 

Next:1 

Next:2 

Next:3 

Sequence complete.