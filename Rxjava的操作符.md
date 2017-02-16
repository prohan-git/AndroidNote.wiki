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
![](https://raw.githubusercontent.com/prohan-git/AndroidNote/master/srcimage/rxjava_creat.png)
![](https://raw.githubusercontent.com/prohan-git/AndroidNote/master/srcimage/rxjava_creat.png)
![](https://raw.githubusercontent.com/prohan-git/AndroidNote/master/srcimage/rxjava_creat.png)
![](https://raw.githubusercontent.com/prohan-git/AndroidNote/master/srcimage/rxjava_creat.png)
![](https://raw.githubusercontent.com/prohan-git/AndroidNote/master/srcimage/rxjava_creat.png)
![](https://raw.githubusercontent.com/prohan-git/AndroidNote/master/srcimage/rxjava_creat.png)
![](https://raw.githubusercontent.com/prohan-git/AndroidNote/master/srcimage/rxjava_creat.png)
![](https://raw.githubusercontent.com/prohan-git/AndroidNote/master/srcimage/rxjava_creat.png)
