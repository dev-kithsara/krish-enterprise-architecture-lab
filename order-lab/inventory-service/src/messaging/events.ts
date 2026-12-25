// Topic names and event shapes shared by order-service and inventory-service.
// (In a real system this would be a shared schema, e.g. in a schema registry.)

export const TOPICS = {
  ordersPlaced: 'orders.placed',
  inventoryResults: 'inventory.results',
} as const;

export interface OrderPlaced {
  eventId: string;
  type: 'OrderPlaced';
  occurredAt: string;
  orderId: string;
  sku: string;
  quantity: number;
}

export interface InventoryResult {
  eventId: string;
  type: 'StockReserved' | 'StockRejected';
  occurredAt: string;
  orderId: string;
  reason?: string;
}
