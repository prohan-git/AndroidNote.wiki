##过滤操作符
```
filter( ) — 过滤数据
takeLast( ) — 只发射最后的N项数据
last( ) — 只发射最后的一项数据
lastOrDefault( ) — 只发射最后的一项数据，如果Observable为空就发射默认值
takeLastBuffer( ) — 将最后的N项数据当做单个数据发射
skip( ) — 跳过开始的N项数据
skipLast( ) — 跳过最后的N项数据
take( ) — 只发射开始的N项数据
first( ) and takeFirst( ) — 只发射第一项数据，或者满足某种条件的第一项数据
firstOrDefault( ) — 只发射第一项数据，如果Observable为空就发射默认值
elementAt( ) — 发射第N项数据
elementAtOrDefault( ) — 发射第N项数据，如果Observable数据少于N项就发射默认值
sample( ) or throttleLast( ) — 定期发射Observable最近的数据
throttleFirst( ) — 定期发射Observable发射的第一项数据
throttleWithTimeout( ) or debounce( ) — 只有当Observable在指定的时间后还没有发射数据时，才发射一个数据
timeout( ) — 如果在一个指定的时间段后还没发射数据，就发射一个异常
distinct( ) — 过滤掉重复数据
distinctUntilChanged( ) — 过滤掉连续重复的数据
ofType( ) — 只发射指定类型的数据
ignoreElements( ) — 丢弃所有的正常数据，只发射错误或完成通知
```
###debounce( )/throttleWithTimeout( )

debounce操作符对源Observable每产生一个结果后，如果在规定的间隔时间内没有别的结果产生，则把这个结果提交给订阅者处理。如果产生另一个就另外开始记时，如果在规定的间隔时间内没有别的结果产生，则把这个结果提交给订阅者处理
值得注意的是，如果源Observable产生的最后一个结果后在规定的时间间隔内调用了onCompleted，那么通过debounce操作符也会把这个结果提交给订阅者。
![](https://raw.githubusercontent.com/prohan-git/AndroidNote/master/srcimage/debounce.png)

debounce操作符的一个变体通过对原始Observable的每一项应用一个函数进行限流，这个函数返回一个Observable。如果原始Observable在这个新生成的Observable终止之前发射了另一个数据，debounce会抑制(suppress)这个数据项。
```java
Observable.create(new Observable.OnSubscribe<Integer>() {
            @Override
            public void call(Subscriber<? super Integer> subscriber) {
                if(subscriber.isUnsubscribed()) return;
                try {
                    //产生结果的间隔时间分别为100、200、300...900毫秒
                    for (int i = 1; i < 10; i++) {
                        subscriber.onNext(i);
                        Thread.sleep(i * 100);
                    }
                    subscriber.onCompleted();
                }catch(Exception e){
                    subscriber.onError(e);
                }
            }
        }).subscribeOn(Schedulers.newThread())
          .debounce(400, TimeUnit.MILLISECONDS)  //超时时间为400毫秒
          .subscribe(
                new Action1<Integer>() {
                    @Override
                    public void call(Integer integer) {
                        System.out.println("Next:" + integer);
                    }
                }, new Action1<Throwable>() {
                    @Override
                    public void call(Throwable throwable) {
                        System.out.println("Error:" + throwable.getMessage());
                    }
                }, new Action0() {
                    @Override
                    public void call() {
                        System.out.println("completed!");
                    }
                });
```
```
Next:4 
Next:5 
Next:6 
Next:7 
Next:8 
Next:9 
completed!
```
###distinct操作符
Distinct的过滤规则是：只允许还没有发射过的数据项通过。
distinct操作符对源Observable产生的结果进行过滤，把重复的结果过滤掉，只输出不重复的结果给订阅者，非常类似于SQL里的distinct关键字。
![](https://raw.githubusercontent.com/prohan-git/AndroidNote/master/srcimage/distinct.png)
```java
Observable.just(1, 2, 1, 1, 2, 3)
          .distinct()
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
```
运行结果如下： 
Next: 1 
Next: 2 
Next: 3 
Sequence complete.
```
#####distinct(Func1)
这个操作符有一个变体接受一个函数。这个函数根据原始Observable发射的数据项产生一个Key，然后，比较这些Key而不是数据本身，来判定两个数据是否是不同的。
#####distinctUntilChanged
RxJava还是实现了一个distinctUntilChanged操作符。它只判定一个数据和它的直接前驱是否是不同的。
#####distinctUntilChanged(Func1)
和distinct(Func1)一样，根据一个函数产生的Key判定两个相邻的数据项是不是不同的。
###elementAt操作符

elementAt操作符在源Observable产生的结果中，仅仅把指定索引的结果提交给订阅者，索引是从0开始的。其流程图如下：
![](https://raw.githubusercontent.com/prohan-git/AndroidNote/master/srcimage/elementAt.png)
```java
Observable.just(1,2,3,4,5,6).elementAt(2)
          .subscribe(
                new Action1<Integer>() {
                    @Override
                    public void call(Integer integer) {
                        System.out.println("Next:" + integer);
                    }
                }, new Action1<Throwable>() {
                    @Override
                    public void call(Throwable throwable) {
                        System.out.println("Error:" + throwable.getMessage());
                    }
                }, new Action0() {
                    @Override
                    public void call() {
                        System.out.println("completed!");
                    }
                });
```
```
运行结果如下： 
Next:3 
completed!
```
#####elementAtOrDefault 
RxJava还实现了elementAtOrDefault操作符。与elementAt的区别是，如果索引值大于数据项数，它会发射一个默认值（通过额外的参数指定），而不是抛出异常。但是如果你传递一个负数索引值，它仍然会抛出一个IndexOutOfBoundsException异常。

###filter( )
filter操作符是对源Observable产生的结果按照指定条件进行过滤，只有满足条件的结果才会提交给订阅者，其流程图如下： 
Filter操作符使用你指定的一个谓词函数测试数据项，只有通过测试的数据才会被发射。
![](https://raw.githubusercontent.com/prohan-git/AndroidNote/master/srcimage/filter.png)
```java
Observable.just(1, 2, 3, 4, 5)
          .filter(new Func1<Integer, Boolean>() {
              @Override
              public Boolean call(Integer item) {
                return( item < 4 );
              }
          }).subscribe(new Subscriber<Integer>() {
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
###ofType操作符
```java
Observable.just(1, "hello world", true, 200L, 0.23f)
          .ofType(Float.class)
          .subscribe(new Subscriber<Object>() {
              @Override
              public void onNext(Object item) {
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
```java
运行结果如下： 
Next: 0.23 
Sequence complete.
```
###first操作符

first操作符是把源Observable产生的结果的第一个提交给订阅者，first操作符可以使用elementAt(0)和take(1)替代。其流程图如下： 
```java
        Observable.just(1,2,3,4,5,6,7,8)
          .first()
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
```
运行结果如下： 
Next: 1 
Sequence complete.
```
####firstOrDefault
与first类似，但是在Observagle没有发射任何数据时发射一个你在参数中指定的默认值。
####firstOrDefault(Func1)
传递一个谓词函数给firstOrDefault，然后发射这个函数判定为true的第一项数据，如果没有数据通过了谓词测试就发射一个默认值。
####single操作符
single操作符也与first类似，但是原始Observable在完成之前正好发射了一次数据，否则它会抛出一个NoSuchElementException。
###single(Func1)
single的变体接受一个谓词函数，发射满足条件的单个值，如果不是正好只有一个数据项满足条件，会以错误通知终止。（只有一个满足）
single操作符是对源Observable的结果进行判断，如果产生的结果满足指定条件的数量不为1，则抛出异常，否则把满足条件的结果提交给订阅者，其流
####singleOrDefault
和firstOrDefault类似，但是如果原始Observable发射超过一个的数据，会以错误通知终止
####singleOrDefault(T,Func1)
和firstOrDefault(T, Func1)类似，如果没有数据满足条件，返回默认值；如果有多个数据满足条件，以错误通知终止。
程图如下：
![](https://raw.githubusercontent.com/prohan-git/AndroidNote/master/srcimage/single.p.png)
###last操作符
只发射最后一项数据，使用没有参数的last操作符。
*  last()只发射最后一项数据，使用没有参数的last操作符
*  last(Func1))只发射最后一项满足条件的数据
*  lastOrDefault(T)只发射最后一项数据，如果原始Observable没有发射任何值，它发射你指定的默认值
*  lastOrDefault(T)只发射满足条件的最后一项数据，如果原始Observable没有发射任何值，它发射你指定的默认值

###ignoreElements操作符
不发射任何数据，只发射Observable的终止通知，IgnoreElements操作符抑制原始Observable发射的所有数据，只允许它的终止通知（onError或onCompleted）通过。
如果你不关心一个Observable发射的数据，但是希望在它完成时或遇到错误终止时收到通知，你可以对Observable使用ignoreElements操作符，它会确保永远不会调用观察者的onNext()方法。
![](https://raw.githubusercontent.com/prohan-git/AndroidNote/master/srcimage/ignoreElements.png)
###sample操作符
定期发射Observable最近发射的数据项
sample操作符定期扫描源Observable产生的结果，在指定的时间间隔范围内对源Observable产生的结果进行采样，其流程图如下：
![](https://raw.githubusercontent.com/prohan-git/AndroidNote/master/srcimage/sample.png)
```java
Observable.create(new Observable.OnSubscribe<Integer>() {
            @Override
            public void call(Subscriber<? super Integer> subscriber) {
                if(subscriber.isUnsubscribed()) return;
                try {
                    //前8个数字产生的时间间隔为1秒，后一个间隔为3秒
                    for (int i = 1; i < 9; i++) {
                        subscriber.onNext(i);
                        Thread.sleep(1000);
                    }
                    Thread.sleep(2000);
                    subscriber.onNext(9);
                    subscriber.onCompleted();
                } catch(Exception e){
                    subscriber.onError(e);
                }
            }
        }).subscribeOn(Schedulers.newThread())
          .sample(2200, TimeUnit.MILLISECONDS)  //采样间隔时间为2200毫秒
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
```
运行结果如下： 
Next: 3 
Next: 5 
Next: 7 
Next: 8 
Sequence complete.
```
throttleFirst与throttleLast/sample不同，在每个采样周期内，它总是发射原始Observable的第一项数据，而不是最近的一项。

###skip操作符
抑制Observable发射的前N项数据
skip操作符针对源Observable产生的结果，跳过前面n个不进行处理，而把后面的结果提交给订阅者处理，其流程图如下：
![](https://raw.githubusercontent.com/prohan-git/AndroidNote/master/srcimage/skip.png)
###SkipLast
抑制Observable发射的后N项数据
![](https://raw.githubusercontent.com/prohan-git/AndroidNote/master/srcimage/skipLast.png)
###take操作符
只发射前面的N项数据
![](https://raw.githubusercontent.com/prohan-git/AndroidNote/master/srcimage/take.png)
```java
Observable.just(1, 2, 3, 4, 5, 6, 7, 8)
          .take(4)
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
```
运行结果如下： 
Next: 1 
Next: 2 
Next: 3 
Next: 4 
Sequence complete.
```
####take(long,TimeUnit))
take的这个变体接受一个时长而不是数量参数。它会丢发射Observable开始的那段时间发射的数据，时长和时间单位通过参数指定。
###takeFirst操作符
类似于first
###takeLast操作符
takeLast.t它会发射在原始Observable的生命周期内最后一段时间内发射的数据。时长和时间单位通过参数指定。
takeLast.n操作符是把源Observable产生的结果的后n项提交给订阅者，提交时机是Observable发布onCompleted通知之时。其流程图如下：
![](https://raw.githubusercontent.com/prohan-git/AndroidNote/master/srcimage/takeLast.n.png)
```java
Observable.just(1,2,3,4,5,6,7).takeLast(2)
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
```
运行结果如下： 
Next: 6 
Next: 7 
Sequence complete.
```