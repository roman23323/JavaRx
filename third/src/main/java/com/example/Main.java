package com.example;

import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;

import io.reactivex.rxjava3.core.Observable;
import io.reactivex.rxjava3.schedulers.Schedulers;

public class Main {
    static String[] supplierIds = {"Д-503", "I-330", "O-90", "R-13"};
    static String[] supplierNames = {"Инженерные поставки", "ООО Мефи", "Ромашковый сад", "Доставка поэзии"};
    static String[] productNames = {"Набор для космолёта", "Рассада", "Сюрприз-набор", "Сборник стихов", "Финики"};
    static int[] prices = {10, 50, -3, 0, 12, 23, 9};
    static int[] quantities = {250, 100, 5, 600};

    static Product generateRandomProduct() {
        ThreadLocalRandom random = ThreadLocalRandom.current();

        int supplierIndex = random.nextInt(supplierIds.length);
        String supplierId = supplierIds[supplierIndex];
        String supplierName = supplierNames[supplierIndex];

        String name = productNames[random.nextInt(productNames.length)];
        int price = prices[random.nextInt(prices.length)];
        int quantity = quantities[random.nextInt(quantities.length)];

        return new Product(supplierId, supplierName, name, price, quantity);
    }

    public static void main(String[] args) throws InterruptedException {
        Observable<Product> stream = Observable.interval(500, TimeUnit.MILLISECONDS)
            .subscribeOn(Schedulers.io())
            .doOnNext(_ ->
                System.out.println("[Создание товаров в потоке " + Thread.currentThread().getName() + "]")
            )
            .take(10)
            .map(_ -> generateRandomProduct());

        stream
            .observeOn(Schedulers.computation())
            .doOnNext(_ -> 
                System.out.println("[Обработка товаров в потоке " + Thread.currentThread().getName() + "]")
            )
            .flatMap(product ->
                Observable.just(product)
                    .map(p -> {
                        if (p.price <= 0) {
                            throw new IllegalArgumentException("Цена товара не может быть меньше или равной 0");
                        }
                        return p;
                    })
                    .onErrorResumeNext(error -> {
                        System.out.println("Некорректный товар: " + error.getMessage());
                        return Observable.empty();
                    })
            )
            .doOnNext(product ->
                System.out.println("[Новый товар] " + product)
            )
            .groupBy(product -> product.supplierName)
            .flatMapSingle(group ->
                group
                    .map(product -> product.price * product.quantity)
                    .reduce(0, Integer::sum)
                    .map(total -> group.getKey() + ": стоимость всех товаров = " + total)
            )
            .subscribe(result -> {
                System.out.println("[Результат] " + result);
            });

        Thread.sleep(10000);
    }
}

class Product {
    public String supplierId;
    public String supplierName;
    public String name;
    public int price;
    public int quantity;

    public Product(String supplierId, String supplierName, String name, int price, int quantity) {
        this.supplierId = supplierId;
        this.supplierName = supplierName;
        this.name = name;
        this.price = price;
        this.quantity = quantity;
    }

    @Override
    public String toString() {
        return supplierId + ", " + supplierName + ", " + name + ", " + price + ", " + quantity;
    }
}

class SupplierCostInfo {
    public String supplierName;
    public int cost;

    public SupplierCostInfo(String supplierName, int cost) {
        this.supplierName = supplierName;
        this.cost = cost;
    }
}